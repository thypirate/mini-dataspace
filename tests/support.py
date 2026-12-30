import asyncio
import threading
import time

import httpx
from schema_support import load_registry, validator

from mini_dataspace.catalog import CONTEXT, offer
from mini_dataspace.config import BASE_URLS, ROOT
from mini_dataspace.transport import HTTPTransport

MESSAGE_SCHEMAS = {
    "ContractRequestMessage": "contract-request-message-schema.json",
    "ContractAgreementMessage": "contract-agreement-message-schema.json",
    "ContractAgreementVerificationMessage": "contract-agreement-verification-message-schema.json",
    "ContractNegotiationEventMessage": "contract-negotiation-event-message-schema.json",
    "ContractNegotiationTerminationMessage": "contract-negotiation-termination-message-schema.json",
    "TransferStartMessage": "transfer-start-message-schema.json",
    "TransferCompletionMessage": "transfer-completion-message-schema.json",
    "TransferTerminationMessage": "transfer-termination-message-schema.json",
}
REQUEST_SCHEMAS = {
    "ContractRequestMessage": "contract-request-message-schema.json",
    "TransferRequestMessage": "transfer-request-message-schema.json",
}
RESPONSE_SCHEMAS = {
    "ContractNegotiation": "contract-negotiation-schema.json",
    "TransferProcess": "transfer-process-schema.json",
}


def request_offer(target: str) -> dict:
    result = offer(f"urn:uuid:mini-dataspace-offer-{target}", target == "nest-locations")
    result["target"] = target
    return result


class ControlledTransport:
    def __init__(self, registry=None):
        self.real = HTTPTransport()
        self.gates: dict[str, threading.Event] = {}
        self.fail_types: set[str] = set()
        self.drop_reply_types: set[str] = set()
        self.seen_types: list[str] = []
        self.seen_events: dict[str, list[asyncio.Event]] = {}
        registry = registry or load_registry()
        self.validators = {
            message_type: validator(schema, registry)
            for message_type, schema in MESSAGE_SCHEMAS.items()
        }

    def gate(self, message_type: str) -> threading.Event:
        event = threading.Event()
        self.gates[message_type] = event
        return event

    def on_seen(self, message_type: str) -> asyncio.Event:
        event = asyncio.Event()
        self.seen_events.setdefault(message_type, []).append(event)
        return event

    async def post(self, url: str, body: dict, token: str) -> int:
        message_type = body["@type"]
        self.validators[message_type].validate(body)
        self.seen_types.append(message_type)
        events = self.seen_events.get(message_type)
        if events:
            events.pop(0).set()
        if message_type in self.fail_types:
            return 500
        gate = self.gates.get(message_type)
        if gate is not None and not await asyncio.to_thread(gate.wait, 2):
            raise httpx.ReadTimeout("gate timeout")
        status = await self.real.post(url, body, token)
        if message_type in self.drop_reply_types:
            raise httpx.ReadTimeout("reply dropped")
        return status


class ValidatingClient:
    def __init__(self, client, registry):
        self.client = client
        self.request_validators = {
            message_type: validator(schema, registry)
            for message_type, schema in REQUEST_SCHEMAS.items()
        }
        self.response_validators = {
            message_type: validator(schema, registry)
            for message_type, schema in RESPONSE_SCHEMAS.items()
        }
        self.request_types: list[str] = []

    async def post(self, url, *, json, headers, **kwargs):
        message_type = json.get("@type")
        assert message_type in self.request_validators, message_type
        self.request_validators[message_type].validate(json)
        self.request_types.append(message_type)
        response = await self.client.post(url, json=json, headers=headers, **kwargs)
        if response.status_code == 201:
            body = response.json()
            response_type = body.get("@type") if isinstance(body, dict) else None
            assert response_type in self.response_validators, response_type
            self.response_validators[response_type].validate(body)
        return response

    async def get(self, url, **kwargs):
        return await self.client.get(url, **kwargs)


class FakeClient:
    def __init__(self, handler):
        self.handler = handler
        self.calls: list[tuple[str, dict]] = []

    async def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        result = self.handler(kwargs["json"])
        if isinstance(result, Exception):
            raise result
        return result


async def wait_for(database, check, timeout=3) -> None:
    def wait() -> None:
        deadline = time.monotonic() + timeout
        with database.condition:
            while not check():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError("Timed out waiting for database state")
                database.condition.wait(remaining)

    await asyncio.to_thread(wait)


def ca_file() -> str:
    return str(ROOT / "certs" / "ca.pem")


def message(kind, consumer_pid, provider_pid, **fields) -> dict:
    return {"@context": CONTEXT, "@type": kind, "consumerPid": consumer_pid,
            "providerPid": provider_pid, **fields}


async def post_as(client, issuer, audience, url, body):
    token = issuer.state.jwt.issue(audience)
    return await client.post(url, json=body, headers={"Authorization": f"Bearer {token}"})


async def get_pair(client, apps, process):
    if process["role"] == "provider":
        consumer = process["peer"]
    else:
        consumer = next(
            member
            for member in ("university", "tours")
            if apps[member].state.database.get_negotiation(consumer_pid=process["consumer_pid"])
        )
    provider_response = await client.get(
        f"{BASE_URLS['ngo']}/dsp/negotiations/{process['provider_pid']}",
        headers={"Authorization": f"Bearer {apps[consumer].state.jwt.issue('ngo')}"},
    )
    consumer_response = await client.get(
        f"{BASE_URLS[consumer]}/dsp/negotiations/{process['consumer_pid']}",
        headers={"Authorization": f"Bearer {apps['ngo'].state.jwt.issue(consumer)}"},
    )
    assert provider_response.status_code == 200, (
        "provider",
        provider_response.text,
        process["role"],
        process["peer"],
        apps["ngo"].state.database.get_negotiation(provider_pid=process["provider_pid"]),
    )
    assert consumer_response.status_code == 200, ("consumer", consumer_response.text)
    assert provider_response.json()["state"] == consumer_response.json()["state"]
    registry = load_registry()
    validator("contract-negotiation-schema.json", registry).validate(provider_response.json())
    validator("contract-negotiation-schema.json", registry).validate(consumer_response.json())
    return provider_response.json()["state"]


def signal_when_waiting(database, name: str) -> threading.Event:
    started = threading.Event()
    original = getattr(database, name)

    def wrapped(*args, **kwargs):
        started.set()
        return original(*args, **kwargs)

    setattr(database, name, wrapped)
    return started

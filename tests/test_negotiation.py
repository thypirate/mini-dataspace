import asyncio
import threading
import time
import uuid
from copy import deepcopy

import httpx
from schema_support import load_registry, validator

from demo import run_connectors
from mini_dataspace import negotiation
from mini_dataspace.catalog import CONTEXT, offer
from mini_dataspace.config import BASE_URLS, ROOT
from mini_dataspace.negotiation import (
    negotiate,
    now_text,
    pid,
    send_agreement,
    send_finalized,
    send_termination,
)
from mini_dataspace.transport import HTTPTransport

MESSAGE_SCHEMAS = {
    "ContractRequestMessage": "contract-request-message-schema.json",
    "ContractAgreementMessage": "contract-agreement-message-schema.json",
    "ContractAgreementVerificationMessage": "contract-agreement-verification-message-schema.json",
    "ContractNegotiationEventMessage": "contract-negotiation-event-message-schema.json",
    "ContractNegotiationTerminationMessage": "contract-negotiation-termination-message-schema.json",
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
        registry = registry or load_registry()
        self.validators = {
            message_type: validator(schema, registry)
            for message_type, schema in MESSAGE_SCHEMAS.items()
        }

    def gate(self, message_type: str) -> threading.Event:
        event = threading.Event()
        self.gates[message_type] = event
        return event

    async def post(self, url: str, body: dict, token: str) -> int:
        message_type = body["@type"]
        self.validators[message_type].validate(body)
        self.seen_types.append(message_type)
        if message_type in self.fail_types:
            return 500
        gate = self.gates.get(message_type)
        if gate is not None:
            if not await asyncio.to_thread(gate.wait, 2):
                raise httpx.ReadTimeout("gate timeout")
        status = await self.real.post(url, body, token)
        if message_type in self.drop_reply_types:
            raise httpx.ReadTimeout("reply dropped")
        return status


class ValidatingClient:
    def __init__(self, client, registry):
        self.client = client
        self.request_validator = validator("contract-request-message-schema.json", registry)
        self.negotiation_validator = validator("contract-negotiation-schema.json", registry)
        self.request_types: list[str] = []

    async def post(self, url, *, json, headers, **kwargs):
        self.request_validator.validate(json)
        self.request_types.append(json.get("@type"))
        response = await self.client.post(url, json=json, headers=headers, **kwargs)
        if response.status_code == 201:
            self.negotiation_validator.validate(response.json())
        return response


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


async def run_three_negotiations(database_dir) -> None:
    registry = load_registry()
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        ndb = apps["ngo"].state.database
        async with httpx.AsyncClient(
            verify=ca_file(), timeout=5, follow_redirects=False
        ) as client:
            http = ValidatingClient(client, registry)
            results = []
            for consumer, target in (
                ("university", "nest-totals"),
                ("university", "nest-locations"),
                ("tours", "nest-totals"),
            ):
                gated = target == "nest-totals" and consumer == "university"
                if gated:
                    gates = {
                        message_type: transport.gate(message_type)
                        for message_type in (
                            "ContractAgreementMessage",
                            "ContractAgreementVerificationMessage",
                            "ContractNegotiationEventMessage",
                        )
                    }
                task = asyncio.create_task(
                    negotiate(apps[consumer], request_offer(target), http)
                )
                if gated:
                    udb = apps[consumer].state.database
                    await wait_for(udb, lambda udb=udb: udb.latest_negotiation() is not None)
                    pending = udb.latest_negotiation()
                    await wait_for(
                        ndb,
                        lambda ndb=ndb, pending=pending: ndb.get_negotiation(
                            consumer_pid=pending["consumer_pid"]
                        )
                        is not None,
                    )
                    provider = ndb.get_negotiation(consumer_pid=pending["consumer_pid"])
                    await wait_for(
                        udb,
                        lambda udb=udb, pending=pending: not udb.get_negotiation(
                            consumer_pid=pending["consumer_pid"]
                        )["provider_pid"].startswith("urn:uuid:pending-"),
                    )
                    assert await get_pair(client, apps, provider) == "REQUESTED"
                    gates["ContractAgreementMessage"].set()
                    await wait_for(
                        ndb,
                        lambda ndb=ndb, provider=provider: ndb.get_negotiation(
                            provider_pid=provider["provider_pid"]
                        )["state"] == "AGREED",
                    )
                    await wait_for(
                        udb,
                        lambda udb=udb, provider=provider: udb.get_negotiation(
                            provider_pid=provider["provider_pid"]
                        )["state"]
                        == "AGREED",
                    )
                    assert await get_pair(client, apps, provider) == "AGREED"
                    gates["ContractAgreementVerificationMessage"].set()
                    await wait_for(
                        ndb,
                        lambda ndb=ndb, provider=provider: ndb.get_negotiation(
                            provider_pid=provider["provider_pid"]
                        )["state"] == "VERIFIED",
                    )
                    await wait_for(
                        udb,
                        lambda udb=udb, provider=provider: udb.get_negotiation(
                            provider_pid=provider["provider_pid"]
                        )["state"]
                        == "VERIFIED",
                    )
                    assert await get_pair(client, apps, provider) == "VERIFIED"
                    gates["ContractNegotiationEventMessage"].set()
                result = await asyncio.wait_for(task, timeout=5)
                assert result["state"] == "FINALIZED"
                await wait_for(
                    ndb, lambda pid=result["provider_pid"]: ndb.get_negotiation(
                        provider_pid=pid)["state"] == "FINALIZED")
                assert await get_pair(client, apps, result) == "FINALIZED"
                results.append(result)

            refused = await negotiate(
                apps["tours"], request_offer("nest-locations"), http
            )
            assert refused["state"] == "TERMINATED"
            await wait_for(
                ndb, lambda pid=refused["provider_pid"]: ndb.get_negotiation(
                    provider_pid=pid)["state"] == "TERMINATED")
            assert await get_pair(client, apps, refused) == "TERMINATED"
            assert apps["ngo"].state.database.audit_count("negotiation_refused") == 1
            results.append(refused)
            assert [item["state"] for item in results].count("FINALIZED") == 3
            assert [item["state"] for item in results].count("TERMINATED") == 1
            assert http.request_types == ["ContractRequestMessage"] * 4
            assert set(transport.seen_types) >= {
                "ContractAgreementMessage",
                "ContractAgreementVerificationMessage",
                "ContractNegotiationEventMessage",
                "ContractNegotiationTerminationMessage",
            }


def test_three_finalized_pairs_and_only_tours_locations_terminated(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_three_negotiations(tmp_path), timeout=15))


async def run_fault_checks(database_dir) -> None:
    registry = load_registry()
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        async with httpx.AsyncClient(
            verify=ca_file(), timeout=5, follow_redirects=False
        ) as client:
            http = ValidatingClient(client, registry)
            provider_url = BASE_URLS["ngo"] + "/dsp/negotiations/request"
            before = apps["ngo"].state.database.negotiation_count()
            before_audit = apps["ngo"].state.database.audit_count()
            for url in (
                provider_url,
                f"{BASE_URLS['university']}/dsp/negotiations/{pid()}/agreement",
                f"{BASE_URLS['ngo']}/dsp/negotiations/{pid()}/agreement/verification",
                f"{BASE_URLS['university']}/dsp/negotiations/{pid()}/events",
                f"{BASE_URLS['university']}/dsp/negotiations/{pid()}/termination",
            ):
                no_token = await client.post(
                    url,
                    content=b"{broken",
                    headers={"Content-Type": "application/json"},
                )
                assert no_token.status_code == 401
            assert apps["ngo"].state.database.audit_count() == before_audit
            error_schema = validator("contract-negotiation-error-schema.json", registry)
            for changed in ("missing-target", "foreign-callback", "changed-rules"):
                body = {
                    "@context": CONTEXT,
                    "@type": "ContractRequestMessage",
                    "consumerPid": pid(),
                    "callbackAddress": BASE_URLS["university"],
                    "offer": request_offer("nest-locations"),
                }
                if changed == "missing-target":
                    del body["offer"]["target"]
                elif changed == "foreign-callback":
                    body["callbackAddress"] = "https://attacker.invalid"
                else:
                    body["offer"]["permission"][0]["constraint"][0]["rightOperand"] = "fun"
                response = await post_as(client, apps["university"], "ngo", provider_url, body)
                assert response.status_code == 400
                error_schema.validate(response.json())
            assert apps["ngo"].state.database.negotiation_count() == before

            process = await negotiate(apps["university"], request_offer("nest-totals"), http)
            assert process["state"] == "FINALIZED"
            consumer_pid = process["consumer_pid"]
            provider_pid = process["provider_pid"]
            agreement = process["agreement"]
            audit_before = apps["university"].state.database.audit_count()
            events_url = f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/events"
            final_event = message(
                "ContractNegotiationEventMessage", consumer_pid, provider_pid,
                eventType="FINALIZED")
            wrong_sender = await post_as(
                client, apps["tours"], "university", events_url, final_event
            )
            assert wrong_sender.status_code == 404
            assert not wrong_sender.content

            late_verification = await post_as(
                client, apps["university"], "ngo",
                f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}"
                "/agreement/verification",
                message("ContractAgreementVerificationMessage", consumer_pid, provider_pid),
            )
            assert late_verification.status_code == 400
            validator("contract-negotiation-error-schema.json", registry).validate(
                late_verification.json()
            )

            duplicate_event = await post_as(
                client, apps["ngo"], "university", events_url, final_event)
            assert duplicate_event.status_code == 400

            swapped = await post_as(
                client, apps["ngo"], "university",
                f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/termination",
                message("ContractNegotiationTerminationMessage", provider_pid, consumer_pid),
            )
            assert swapped.status_code == 400
            assert apps["university"].state.database.get_negotiation(
                provider_pid=provider_pid
            )["state"] == "FINALIZED"
            assert apps["university"].state.database.audit_count() == audit_before

            # A FINALIZED event without the required verification cannot change AGREED.
            pending = pid()
            provider_pending = pid()
            pending_offer = request_offer("nest-totals")
            apps["university"].state.database.create_negotiation(
                provider_pending, pending, "consumer", "ngo", pending_offer
            )
            apps["university"].state.database.transition(
                provider_pending, "REQUESTED", "AGREED", now_text(apps["university"]),
                "test_setup")
            missing_verification = await post_as(
                client, apps["ngo"], "university",
                f"{BASE_URLS['university']}/dsp/negotiations/{pending}/events",
                message("ContractNegotiationEventMessage", pending, provider_pending,
                        eventType="FINALIZED"),
            )
            assert missing_verification.status_code == 400
            assert apps["university"].state.database.get_negotiation(
                provider_pid=provider_pending
            )["state"] == "AGREED"

            # Agreement fields are mandatory and must use valid formats.
            for changed in (
                "missing-timestamp",
                "wrong-target",
                "bad-agreement-id",
                "noncanonical-agreement-id",
                "space-timestamp",
            ):
                early = pid()
                early_provider = pid()
                apps["university"].state.database.create_negotiation(
                    early_provider, early, "consumer", "ngo", pending_offer
                )
                bad_agreement = deepcopy(agreement)
                if changed == "missing-timestamp":
                    del bad_agreement["timestamp"]
                elif changed == "wrong-target":
                    bad_agreement["target"] = "nest-locations"
                elif changed == "bad-agreement-id":
                    bad_agreement["@id"] = "urn:uuid:x"
                elif changed == "noncanonical-agreement-id":
                    bad_agreement["@id"] = "urn:uuid:" + uuid.uuid4().hex
                else:
                    bad_agreement["timestamp"] = bad_agreement["timestamp"].replace("T", " ")
                response = await post_as(
                    client, apps["ngo"], "university",
                    f"{BASE_URLS['university']}/dsp/negotiations/{early}/agreement",
                    message("ContractAgreementMessage", early, early_provider,
                            agreement=bad_agreement),
                )
                assert response.status_code == 400
                assert apps["university"].state.database.get_negotiation(
                    provider_pid=early_provider
                )["state"] == "REQUESTED"

            # A lost ACK blocks the sender. A later call uses fresh PIDs and succeeds.
            transport.fail_types.add("ContractAgreementMessage")
            failed = await negotiate(apps["tours"], request_offer("nest-totals"), http)
            assert failed["blocked"] == 1
            assert failed["state"] == "REQUESTED"
            failed_provider = apps["ngo"].state.database.get_negotiation(
                consumer_pid=failed["consumer_pid"]
            )
            assert failed_provider["blocked"] == 1
            assert apps["ngo"].state.database.audit_count("callback_failed") >= 1
            transport.fail_types.clear()
            fresh = await negotiate(apps["tours"], request_offer("nest-totals"), http)
            assert fresh["state"] == "FINALIZED"
            assert fresh["consumer_pid"] != failed["consumer_pid"]
            assert fresh["provider_pid"] != failed["provider_pid"]


def test_negotiation_faults_have_no_unauthorized_effect(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_fault_checks(tmp_path), timeout=20))


def signal_when_waiting(database, name: str) -> threading.Event:
    started = threading.Event()
    original = getattr(database, name)

    def wrapped(*args, **kwargs):
        started.set()
        return original(*args, **kwargs)

    setattr(database, name, wrapped)
    return started


async def run_early_delivery_checks(database_dir) -> None:
    registry = load_registry()
    offer_body = request_offer("nest-totals")
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        async with httpx.AsyncClient(
            verify=ca_file(), timeout=5, follow_redirects=False
        ) as client:
            university = apps["university"]
            udb = university.state.database

            # A consumer GET waits for the providerPid binding and never shows the placeholder.
            provider_pid = pid()
            consumer_pid = pid()
            pending_pid = "urn:uuid:pending-" + pid()
            udb.create_negotiation(pending_pid, consumer_pid, "consumer", "ngo", offer_body)
            started = signal_when_waiting(udb, "wait_for_provider_pid")
            token = apps["ngo"].state.jwt.issue("university")
            task = asyncio.create_task(
                client.get(
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}",
                    headers={"Authorization": f"Bearer {token}"},
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            udb.bind_provider_pid(consumer_pid, provider_pid)
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert response.json()["providerPid"] == provider_pid

            # A blocked pending row returns an empty 404 on GET.
            provider_pid = pid()
            consumer_pid = pid()
            pending_pid = "urn:uuid:pending-" + pid()
            udb.create_negotiation(pending_pid, consumer_pid, "consumer", "ngo", offer_body)
            udb.block_negotiation(pending_pid, now_text(university), "request failed")
            response = await client.get(
                f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}",
                headers={
                    "Authorization": f"Bearer {apps['ngo'].state.jwt.issue('university')}"
                },
            )
            assert response.status_code == 404
            assert not response.content

            # An agreement waits for the providerPid binding from the 201 response.
            provider_pid = pid()
            consumer_pid = pid()
            pending_pid = "urn:uuid:pending-" + pid()
            udb.create_negotiation(pending_pid, consumer_pid, "consumer", "ngo", offer_body)
            started = signal_when_waiting(udb, "wait_for_provider_pid")
            agreement = {
                **offer_body,
                "@id": pid(),
                "@type": "Agreement",
                "assigner": "ngo",
                "assignee": "university",
                "timestamp": now_text(university),
            }
            agreement_url = (
                f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/agreement"
            )
            task = asyncio.create_task(
                post_as(client, apps["ngo"], "university", agreement_url, message(
                    "ContractAgreementMessage", consumer_pid, provider_pid, agreement=agreement
                ))
            )
            assert await asyncio.to_thread(started.wait, 1)
            udb.bind_provider_pid(consumer_pid, provider_pid)
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert udb.get_negotiation(provider_pid=provider_pid)["state"] == "AGREED"

            # A termination waits for the providerPid binding from the 201 response.
            provider_pid = pid()
            consumer_pid = pid()
            pending_pid = "urn:uuid:pending-" + pid()
            udb.create_negotiation(pending_pid, consumer_pid, "consumer", "ngo", offer_body)
            started = signal_when_waiting(udb, "wait_for_provider_pid")
            task = asyncio.create_task(
                post_as(
                    client, apps["ngo"], "university",
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}"
                    "/termination",
                    message("ContractNegotiationTerminationMessage", consumer_pid, provider_pid),
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            udb.bind_provider_pid(consumer_pid, provider_pid)
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert udb.get_negotiation(provider_pid=provider_pid)["state"] == "TERMINATED"

            # A provider termination waits for the consumer to save VERIFIED.
            provider_pid = pid()
            consumer_pid = pid()
            udb.create_negotiation(provider_pid, consumer_pid, "consumer", "ngo", offer_body)
            udb.transition(
                provider_pid, "REQUESTED", "AGREED", now_text(university), "test_setup"
            )
            started = signal_when_waiting(udb, "wait_for_state")
            task = asyncio.create_task(
                post_as(
                    client, apps["ngo"], "university",
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}"
                    "/termination",
                    message("ContractNegotiationTerminationMessage", consumer_pid, provider_pid),
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            udb.transition(
                provider_pid, "AGREED", "VERIFIED", now_text(university), "test_setup"
            )
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert udb.get_negotiation(provider_pid=provider_pid)["state"] == "TERMINATED"

            # Verification waits for the provider to save AGREED after its ACK.
            ndb = apps["ngo"].state.database
            provider_pid = pid()
            consumer_pid = pid()
            ndb.create_negotiation(
                provider_pid, consumer_pid, "provider", "university", offer_body)
            started = signal_when_waiting(ndb, "wait_for_state")
            task = asyncio.create_task(
                post_as(
                    client, apps["university"], "ngo",
                    f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}"
                    "/agreement/verification",
                    message("ContractAgreementVerificationMessage", consumer_pid, provider_pid),
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            ndb.transition(
                provider_pid, "REQUESTED", "AGREED", now_text(apps["ngo"]), "test_setup"
            )
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert ndb.get_negotiation(provider_pid=provider_pid)["state"] == "VERIFIED"

            # The FINALIZED event waits for the consumer to save VERIFIED after its ACK.
            provider_pid = pid()
            consumer_pid = pid()
            udb.create_negotiation(provider_pid, consumer_pid, "consumer", "ngo", offer_body)
            udb.transition(
                provider_pid, "REQUESTED", "AGREED", now_text(university), "test_setup"
            )
            started = signal_when_waiting(udb, "wait_for_state")
            task = asyncio.create_task(
                post_as(
                    client, apps["ngo"], "university",
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/events",
                    message("ContractNegotiationEventMessage", consumer_pid, provider_pid,
                            eventType="FINALIZED"),
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            udb.transition(
                provider_pid, "AGREED", "VERIFIED", now_text(university), "test_setup"
            )
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert udb.get_negotiation(provider_pid=provider_pid)["state"] == "FINALIZED"

            # The refusal helper only sends from a provider in REQUESTED.
            provider_pid = pid()
            consumer_pid = pid()
            ndb.create_negotiation(
                provider_pid, consumer_pid, "provider", "university", offer_body)
            ndb.transition(
                provider_pid, "REQUESTED", "AGREED", now_text(apps["ngo"]), "test_setup"
            )
            seen_before = len(transport.seen_types)
            await send_termination(apps["ngo"], provider_pid)
            assert len(transport.seen_types) == seen_before
            assert ndb.get_negotiation(provider_pid=provider_pid)["state"] == "AGREED"

            provider_pid = pid()
            consumer_pid = pid()
            udb.create_negotiation(provider_pid, consumer_pid, "consumer", "ngo", offer_body)
            seen_before = len(transport.seen_types)
            await send_termination(apps["university"], provider_pid)
            assert len(transport.seen_types) == seen_before
            assert udb.get_negotiation(provider_pid=provider_pid)["state"] == "REQUESTED"

            # An already bound providerPid returns at once, without a full timeout wait.
            tdb = apps["tours"].state.database
            provider_pid = pid()
            consumer_pid = pid()
            tdb.create_negotiation(provider_pid, consumer_pid, "consumer", "ngo", offer_body)
            tdb.bind_provider_pid(consumer_pid, provider_pid)
            started_at = time.monotonic()
            assert tdb.wait_for_provider_pid(consumer_pid) == provider_pid
            assert time.monotonic() - started_at < 0.5


def test_early_messages_wait_for_state_save(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_early_delivery_checks(tmp_path), timeout=20))


async def run_termination_matrix(database_dir) -> None:
    registry = load_registry()
    error_schema = validator("contract-negotiation-error-schema.json", registry)
    offer_body = request_offer("nest-totals")
    states = ("REQUESTED", "AGREED", "VERIFIED", "FINALIZED", "TERMINATED")
    with run_connectors(database_dir=database_dir) as apps:
        async with httpx.AsyncClient(
            verify=ca_file(), timeout=5, follow_redirects=False
        ) as client:
            for sender_role in ("consumer", "provider"):
                if sender_role == "consumer":
                    receiver, receiver_role, sender = "ngo", "provider", "university"
                    allowed = {"REQUESTED", "AGREED"}
                else:
                    receiver, receiver_role, sender = "university", "consumer", "ngo"
                    allowed = {"REQUESTED", "VERIFIED"}
                app = apps[receiver]
                database = app.state.database
                for state in states:
                    provider_pid = pid()
                    consumer_pid = pid()
                    database.create_negotiation(
                        provider_pid, consumer_pid, receiver_role, sender, offer_body
                    )
                    if state == "TERMINATED":
                        database.transition(
                            provider_pid,
                            "REQUESTED",
                            "TERMINATED",
                            now_text(app),
                            "test_setup",
                        )
                    elif state != "REQUESTED":
                        previous = "REQUESTED"
                        for next_state in ("AGREED", "VERIFIED", "FINALIZED"):
                            database.transition(
                                provider_pid,
                                previous,
                                next_state,
                                now_text(app),
                                "test_setup",
                            )
                            previous = next_state
                            if next_state == state:
                                break
                    path_pid = provider_pid if receiver_role == "provider" else consumer_pid
                    audit_before = database.audit_count()
                    response = await post_as(
                        client, apps[sender], receiver,
                        f"{BASE_URLS[receiver]}/dsp/negotiations/{path_pid}/termination",
                        message("ContractNegotiationTerminationMessage", consumer_pid,
                                provider_pid),
                    )
                    process = database.get_negotiation(provider_pid=provider_pid)
                    if state in allowed:
                        assert response.status_code == 200
                        assert process["state"] == "TERMINATED"
                        assert database.audit_count() == audit_before + 1
                    else:
                        assert response.status_code == 400
                        assert process["state"] == state
                        assert database.audit_count() == audit_before
                        error_schema.validate(response.json())


def test_termination_by_each_side_in_each_state(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_termination_matrix(tmp_path), timeout=30))


async def run_request_pid_and_callback_checks(database_dir) -> None:
    registry = load_registry()
    offer_body = request_offer("nest-totals")
    error_schema = validator("contract-negotiation-error-schema.json", registry)
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        ndb = apps["ngo"].state.database
        udb = apps["university"].state.database
        async with httpx.AsyncClient(
            verify=ca_file(), timeout=5, follow_redirects=False
        ) as client:
            url = BASE_URLS["ngo"] + "/dsp/negotiations/request"
            for bad_pid in (
                "urn:uuid:x/../../../health?a=",
                "urn:uuid:" + uuid.uuid4().hex,
                "not-a-urn",
            ):
                body = {
                    "@context": CONTEXT,
                    "@type": "ContractRequestMessage",
                    "consumerPid": bad_pid,
                    "callbackAddress": BASE_URLS["university"],
                    "offer": offer_body,
                }
                response = await post_as(client, apps["university"], "ngo", url, body)
                assert response.status_code == 400
                assert not response.content
            callback_pid = pid()
            for callback in ([], {}):
                body = {
                    "@context": CONTEXT,
                    "@type": "ContractRequestMessage",
                    "consumerPid": callback_pid,
                    "callbackAddress": callback,
                    "offer": offer_body,
                }
                response = await post_as(client, apps["university"], "ngo", url, body)
                assert response.status_code == 400
                error_schema.validate(response.json())
            assert ndb.negotiation_count() == 0
            assert ndb.audit_count() == 0

            consumer_pid = pid()
            udb.create_negotiation(
                "urn:uuid:pending-" + pid(), consumer_pid, "consumer", "ngo", offer_body
            )
            body = {
                "@context": CONTEXT,
                "@type": "ContractRequestMessage",
                "consumerPid": consumer_pid,
                "callbackAddress": BASE_URLS["university"] + "/",
                "offer": offer_body,
            }
            response = await post_as(client, apps["university"], "ngo", url, body)
            assert response.status_code == 201
            validator("contract-negotiation-schema.json", registry).validate(response.json())
            provider_pid = response.json()["providerPid"]
            udb.bind_provider_pid(consumer_pid, provider_pid)
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(provider_pid=provider_pid)["state"] == "FINALIZED",
                timeout=5,
            )
            await wait_for(
                udb,
                lambda: udb.get_negotiation(provider_pid=provider_pid)["state"] == "FINALIZED",
                timeout=5,
            )


def test_request_pid_and_callback_checks(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_request_pid_and_callback_checks(tmp_path), timeout=15))


async def run_invalid_201_checks(database_dir) -> None:
    offer_body = request_offer("nest-totals")
    with run_connectors(database_dir=database_dir) as apps:
        tdb = apps["tours"].state.database
        async with httpx.AsyncClient(
            verify=ca_file(), timeout=5, follow_redirects=False
        ) as client:
            def valid_response(body):
                return {
                    "@context": CONTEXT,
                    "@type": "ContractNegotiation",
                    "consumerPid": body["consumerPid"],
                    "providerPid": pid(),
                    "state": "REQUESTED",
                }

            def with_changes(changes):
                def handler(body):
                    result = valid_response(body)
                    result.update(changes)
                    return httpx.Response(201, json=result)

                return handler

            def without(field):
                def handler(body):
                    result = valid_response(body)
                    del result[field]
                    return httpx.Response(201, json=result)

                return handler

            cases = {
                "non-json": lambda body: httpx.Response(
                    201, content=b"not json", headers={"Content-Type": "application/json"}
                ),
                "array": lambda body: httpx.Response(
                    201, content=b"[1, 2]", headers={"Content-Type": "application/json"}
                ),
                "missing-type": without("@type"),
                "missing-context": without("@context"),
                "bad-provider-pid": with_changes({"providerPid": "urn:uuid:x"}),
                "noncanonical-provider-pid": with_changes(
                    {"providerPid": "urn:uuid:" + uuid.uuid4().hex}
                ),
                "timeout": lambda body: httpx.ReadTimeout("slow provider"),
            }
            for name, handler in cases.items():
                before_rows = tdb.negotiation_count()
                before_audit = tdb.audit_count()
                before_failed = tdb.audit_count("callback_failed")
                fake = FakeClient(handler)
                process = await negotiate(apps["tours"], offer_body, fake)
                assert process["blocked"] == 1, name
                assert process["state"] == "REQUESTED", name
                assert process["provider_pid"].startswith("urn:uuid:pending-"), name
                assert tdb.negotiation_count() == before_rows + 1, name
                assert tdb.audit_count() == before_audit + 1, name
                assert tdb.audit_count("callback_failed") == before_failed + 1, name
                url, kwargs = fake.calls[0]
                assert url == BASE_URLS["ngo"] + "/dsp/negotiations/request"
                assert kwargs["follow_redirects"] is False
                assert kwargs["timeout"] == negotiation.REQUEST_TIMEOUT
                response = await client.get(
                    f"{BASE_URLS['tours']}/dsp/negotiations/{process['consumer_pid']}",
                    headers={
                        "Authorization": f"Bearer {apps['ngo'].state.jwt.issue('tours')}"
                    },
                )
                assert response.status_code == 404, name
                assert not response.content, name
                tdb.block_negotiation(
                    process["provider_pid"], now_text(apps["tours"]), "again"
                )
                assert tdb.audit_count() == before_audit + 1, name

            existing_provider = pid()
            existing_consumer = pid()
            tdb.create_negotiation(
                existing_provider,
                existing_consumer,
                "consumer",
                "ngo",
                offer_body,
            )
            before_rows = tdb.negotiation_count()
            before_audit = tdb.audit_count()
            fake = FakeClient(
                lambda body: httpx.Response(
                    201,
                    json={
                        "@context": CONTEXT,
                        "@type": "ContractNegotiation",
                        "consumerPid": body["consumerPid"],
                        "providerPid": existing_provider,
                        "state": "REQUESTED",
                    },
                )
            )
            process = await negotiate(apps["tours"], offer_body, fake)
            assert process["blocked"] == 1
            assert process["provider_pid"].startswith("urn:uuid:pending-")
            assert tdb.negotiation_count() == before_rows + 1
            assert tdb.audit_count() == before_audit + 1
            existing = tdb.get_negotiation(provider_pid=existing_provider)
            assert existing["blocked"] == 0
            assert existing["consumer_pid"] == existing_consumer


def test_negotiate_rejects_invalid_201_and_uses_trusted_base(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_invalid_201_checks(tmp_path), timeout=15))


async def run_verification_deadline_checks(database_dir) -> None:
    registry = load_registry()
    offer_body = request_offer("nest-totals")
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        transport.fail_types.add("ContractAgreementVerificationMessage")
        provider_app = apps["ngo"]
        ndb = provider_app.state.database
        udb = apps["university"].state.database
        provider_pid = pid()
        consumer_pid = pid()
        agreement = {
            **offer_body,
            "@id": pid(),
            "@type": "Agreement",
            "assigner": "ngo",
            "assignee": "university",
            "timestamp": now_text(provider_app),
        }
        ndb.create_negotiation(
            provider_pid,
            consumer_pid,
            "provider",
            "university",
            offer_body,
            agreement,
        )
        udb.create_negotiation(
            provider_pid, consumer_pid, "consumer", "ngo", offer_body
        )
        before_failed = ndb.audit_count("callback_failed")
        await send_agreement(provider_app, provider_pid)
        await wait_for(
            udb,
            lambda: udb.get_negotiation(provider_pid=provider_pid)["blocked"] == 1,
        )
        process = ndb.get_negotiation(provider_pid=provider_pid)
        assert process["blocked"] == 1
        assert process["state"] == "AGREED"
        assert ndb.audit_count("callback_failed") == before_failed + 1
        async with httpx.AsyncClient(
            verify=ca_file(), timeout=5, follow_redirects=False
        ) as client:
            late = await post_as(
                client,
                apps["university"],
                "ngo",
                f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}"
                "/agreement/verification",
                message("ContractAgreementVerificationMessage", consumer_pid, provider_pid),
            )
            assert late.status_code == 400
            validator("contract-negotiation-error-schema.json", registry).validate(
                late.json()
            )
            assert ndb.get_negotiation(provider_pid=provider_pid)["state"] == "AGREED"
            transport.fail_types.clear()
            http = ValidatingClient(client, registry)
            fresh = await negotiate(apps["university"], offer_body, http)
            assert fresh["state"] == "FINALIZED"
            assert fresh["provider_pid"] != provider_pid
            assert fresh["consumer_pid"] != consumer_pid

            # A stale timeout snapshot must not block a row that reached VERIFIED.
            race_provider, race_consumer = pid(), pid()
            race_agreement = {
                **offer_body, "@id": pid(), "@type": "Agreement",
                "assigner": "ngo", "assignee": "university",
                "timestamp": now_text(provider_app),
            }
            ndb.create_negotiation(
                race_provider, race_consumer, "provider", "university",
                offer_body, race_agreement,
            )
            udb.create_negotiation(
                race_provider, race_consumer, "consumer", "ngo", offer_body
            )
            for state in ("AGREED", "VERIFIED"):
                previous = "REQUESTED" if state == "AGREED" else "AGREED"
                udb.transition(
                    race_provider, previous, state,
                    now_text(apps["university"]), "test_setup",
                )
            failed_before = ndb.audit_count("callback_failed")

            class AckTransport:
                async def post(self, url, body, token):
                    return 200

            original_transport = provider_app.state.transport
            original_wait = ndb.wait_for_state

            def verified_before_block(*args):
                snapshot = ndb.get_negotiation(provider_pid=race_provider)
                ndb.transition(
                    race_provider, "AGREED", "VERIFIED",
                    now_text(provider_app), "test_setup",
                )
                return snapshot

            provider_app.state.transport = AckTransport()
            ndb.wait_for_state = verified_before_block
            try:
                await send_agreement(provider_app, race_provider)
            finally:
                ndb.wait_for_state = original_wait
                provider_app.state.transport = original_transport
            race_row = ndb.get_negotiation(provider_pid=race_provider)
            assert race_row["state"] == "VERIFIED"
            assert race_row["blocked"] == 0
            assert ndb.audit_count("callback_failed") == failed_before
            await send_finalized(provider_app, race_provider)
            for db in (ndb, udb):
                assert db.get_negotiation(provider_pid=race_provider)["state"] == (
                    "FINALIZED")
            assert ndb.audit_count("callback_failed") == failed_before


def test_agreement_expires_without_verification(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(negotiation, "VERIFICATION_TIMEOUT", 0.2)
    asyncio.run(asyncio.wait_for(run_verification_deadline_checks(tmp_path), timeout=15))


async def run_lost_reply_checks(database_dir) -> None:
    registry = load_registry()
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        provider_app = apps["ngo"]
        ndb = provider_app.state.database
        udb = apps["university"].state.database
        offer_body = request_offer("nest-totals")
        async with httpx.AsyncClient(
            verify=ca_file(), timeout=5, follow_redirects=False
        ) as client:
            http = ValidatingClient(client, registry)
            # FINALIZED and TERMINATED rows cannot be blocked, and blocking audits once.
            terminal_pid = pid()
            ndb.create_negotiation(
                terminal_pid, pid(), "provider", "university", offer_body
            )
            for previous, next_state in (
                ("REQUESTED", "AGREED"),
                ("AGREED", "VERIFIED"),
                ("VERIFIED", "FINALIZED"),
            ):
                ndb.transition(
                    terminal_pid, previous, next_state, now_text(provider_app), "test_setup"
                )
            audit_before = ndb.audit_count()
            assert (
                ndb.block_negotiation(terminal_pid, now_text(provider_app), "late") is False
            )
            assert ndb.get_negotiation(provider_pid=terminal_pid)["blocked"] == 0
            assert ndb.audit_count() == audit_before
            ended_pid = pid()
            ndb.create_negotiation(ended_pid, pid(), "provider", "university", offer_body)
            ndb.transition(
                ended_pid,
                "REQUESTED",
                "TERMINATED",
                now_text(provider_app),
                "test_setup",
            )
            audit_before = ndb.audit_count()
            assert ndb.block_negotiation(ended_pid, now_text(provider_app), "late") is False
            assert ndb.get_negotiation(provider_pid=ended_pid)["blocked"] == 0
            assert ndb.audit_count() == audit_before

            # A dropped refusal termination reply blocks only the provider.
            transport.drop_reply_types = {"ContractNegotiationTerminationMessage"}
            provider_failed = ndb.audit_count("callback_failed")
            refused = await negotiate(apps["tours"], request_offer("nest-locations"), http)
            assert refused["state"] == "TERMINATED"
            assert refused["blocked"] == 0
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(consumer_pid=refused["consumer_pid"])["blocked"]
                == 1,
            )
            provider_row = ndb.get_negotiation(consumer_pid=refused["consumer_pid"])
            assert provider_row["state"] == "REQUESTED"
            assert ndb.audit_count("callback_failed") == provider_failed + 1
            transport.drop_reply_types.clear()

            # A dropped agreement reply blocks both sides and audits one failure each.
            transport.drop_reply_types = {"ContractAgreementMessage"}
            provider_failed = ndb.audit_count("callback_failed")
            consumer_failed = udb.audit_count("callback_failed")
            result = await negotiate(apps["university"], offer_body, http)
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(consumer_pid=result["consumer_pid"])["blocked"]
                == 1,
            )
            await wait_for(
                udb,
                lambda: udb.get_negotiation(consumer_pid=result["consumer_pid"])["blocked"]
                == 1,
            )
            provider_row = ndb.get_negotiation(consumer_pid=result["consumer_pid"])
            consumer_row = udb.get_negotiation(consumer_pid=result["consumer_pid"])
            assert provider_row["state"] == "REQUESTED"
            assert consumer_row["state"] == "AGREED"
            assert ndb.audit_count("callback_failed") == provider_failed + 1
            assert udb.audit_count("callback_failed") == consumer_failed + 1
            transport.drop_reply_types.clear()

            # A dropped verification reply logs exactly one failure on each side.
            transport.drop_reply_types = {"ContractAgreementVerificationMessage"}
            provider_failed = ndb.audit_count("callback_failed")
            consumer_failed = udb.audit_count("callback_failed")
            result = await negotiate(apps["university"], offer_body, http)
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(consumer_pid=result["consumer_pid"])["blocked"]
                == 1,
            )
            await wait_for(
                udb,
                lambda: udb.get_negotiation(consumer_pid=result["consumer_pid"])["blocked"]
                == 1,
            )
            provider_row = ndb.get_negotiation(consumer_pid=result["consumer_pid"])
            consumer_row = udb.get_negotiation(consumer_pid=result["consumer_pid"])
            assert provider_row["state"] == "VERIFIED"
            assert consumer_row["state"] == "AGREED"
            assert ndb.audit_count("callback_failed") == provider_failed + 1
            assert udb.audit_count("callback_failed") == consumer_failed + 1
            transport.drop_reply_types.clear()

            # A dropped FINALIZED reply leaves the consumer FINALIZED and blocks the provider.
            transport.drop_reply_types = {"ContractNegotiationEventMessage"}
            provider_failed = ndb.audit_count("callback_failed")
            result = await negotiate(apps["university"], offer_body, http)
            assert result["state"] == "FINALIZED"
            assert result["blocked"] == 0
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(consumer_pid=result["consumer_pid"])["blocked"]
                == 1,
            )
            provider_row = ndb.get_negotiation(consumer_pid=result["consumer_pid"])
            consumer_row = udb.get_negotiation(consumer_pid=result["consumer_pid"])
            assert provider_row["state"] == "VERIFIED"
            assert consumer_row["state"] == "FINALIZED"
            assert consumer_row["blocked"] == 0
            assert ndb.audit_count("callback_failed") == provider_failed + 1
            transport.drop_reply_types.clear()
            fresh = await negotiate(apps["university"], offer_body, http)
            assert fresh["state"] == "FINALIZED"
            assert fresh["provider_pid"] != result["provider_pid"]


def test_lost_replies_block_once_and_reject_late_messages(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_lost_reply_checks(tmp_path), timeout=25))


async def run_outsider_checks(database_dir) -> None:
    registry = load_registry()
    offer_body = request_offer("nest-totals")
    error_schema = validator("contract-negotiation-error-schema.json", registry)
    with run_connectors(database_dir=database_dir) as apps:
        ndb = apps["ngo"].state.database
        udb = apps["university"].state.database
        provider_pid = pid()
        consumer_pid = pid()
        ndb.create_negotiation(
            provider_pid, consumer_pid, "provider", "university", offer_body
        )
        udb.create_negotiation(
            provider_pid, consumer_pid, "consumer", "ngo", offer_body
        )
        async with httpx.AsyncClient(
            verify=ca_file(), timeout=5, follow_redirects=False
        ) as client:
            outsider = apps["tours"]
            before_ndb = ndb.audit_count()
            before_udb = udb.audit_count()
            routes = [
                (
                    "POST",
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/agreement",
                    "university",
                    message(
                        "ContractAgreementMessage",
                        consumer_pid,
                        provider_pid,
                        agreement={
                            **offer_body,
                            "@id": pid(),
                            "@type": "Agreement",
                            "assigner": "ngo",
                            "assignee": "university",
                            "timestamp": now_text(apps["ngo"]),
                        },
                    ),
                ),
                (
                    "POST",
                    f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}"
                    "/agreement/verification",
                    "ngo",
                    message(
                        "ContractAgreementVerificationMessage", consumer_pid, provider_pid
                    ),
                ),
                (
                    "POST",
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/events",
                    "university",
                    message(
                        "ContractNegotiationEventMessage",
                        consumer_pid,
                        provider_pid,
                        eventType="FINALIZED",
                    ),
                ),
                (
                    "POST",
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}"
                    "/termination",
                    "university",
                    message(
                        "ContractNegotiationTerminationMessage", consumer_pid, provider_pid
                    ),
                ),
                (
                    "POST",
                    f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}/termination",
                    "ngo",
                    message(
                        "ContractNegotiationTerminationMessage", consumer_pid, provider_pid
                    ),
                ),
                (
                    "GET",
                    f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}",
                    "ngo",
                    None,
                ),
                (
                    "GET",
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}",
                    "university",
                    None,
                ),
            ]
            for method, url, audience, body in routes:
                if method == "GET":
                    response = await client.get(
                        url,
                        headers={
                            "Authorization": f"Bearer {outsider.state.jwt.issue(audience)}"
                        },
                    )
                    assert response.status_code == 404
                    assert not response.content
                    continue
                malformed = await client.post(
                    url,
                    content=b"{broken",
                    headers={
                        "Authorization": f"Bearer {outsider.state.jwt.issue(audience)}",
                        "Content-Type": "application/json",
                    },
                )
                assert malformed.status_code == 404
                assert not malformed.content
                valid = await post_as(client, outsider, audience, url, body)
                assert valid.status_code == 404
                assert not valid.content

            bad_bodies = (
                b'{"a":' * 2000 + b"1" + b"}" * 2000,
                b'{"n":' + b"9" * 5000 + b"}",
                b'{"consumerPid": "\\ud800", "providerPid": "\\ud800"}',
            )
            bad_routes = [
                (f"{BASE_URLS['ngo']}/dsp/negotiations/request", "university", "ngo"),
                (f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/agreement",
                 "ngo", "university"),
                (f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}"
                 "/agreement/verification", "university", "ngo"),
                (f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/events",
                 "ngo", "university"),
                (f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}"
                 "/termination", "ngo", "university"),
            ]
            for content in bad_bodies:
                for url, sender, audience in bad_routes:
                    token = apps[sender].state.jwt.issue(audience)
                    response = await client.post(
                        url, content=content, headers={
                            "Authorization": f"Bearer {token}",
                            "Content-Type": "application/json",
                        })
                    assert response.status_code == 400
                    assert not response.content
            assert ndb.audit_count() == before_ndb
            assert udb.audit_count() == before_udb
            assert ndb.get_negotiation(provider_pid=provider_pid)["state"] == "REQUESTED"
            assert udb.get_negotiation(provider_pid=provider_pid)["state"] == "REQUESTED"

            owner = apps["ngo"].state.jwt.issue("university")
            malformed = await client.post(
                f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/termination",
                content=b"{broken",
                headers={
                    "Authorization": f"Bearer {owner}",
                    "Content-Type": "application/json",
                },
            )
            assert malformed.status_code == 400
            assert udb.audit_count() == before_udb
            for bad in ("empty-reason", "reason-not-list", "code-not-string"):
                body = message(
                    "ContractNegotiationTerminationMessage", consumer_pid, provider_pid
                )
                if bad == "empty-reason":
                    body["reason"] = []
                elif bad == "reason-not-list":
                    body["reason"] = "no"
                else:
                    body["code"] = 1
                response = await post_as(
                    client, apps["ngo"], "university",
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}"
                    "/termination",
                    body,
                )
                assert response.status_code == 400
                error_schema.validate(response.json())
                assert (
                    udb.get_negotiation(provider_pid=provider_pid)["state"] == "REQUESTED"
                )
                assert udb.audit_count() == before_udb


def test_outsider_gets_404_and_invalid_termination_is_rejected(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_outsider_checks(tmp_path), timeout=15))

import asyncio
import hashlib
import hmac
import json
import secrets
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from fastapi import BackgroundTasks, FastAPI, Request, Response
from fastapi.responses import JSONResponse

from .catalog import CONTEXT
from .db import NEGOTIATION, TRANSFER, Database
from .negotiation import (
    PENDING_PREFIX,
    REQUEST_TIMEOUT,
    bind_consumer_process,
    common_message,
    identity_or_error,
    is_uuid_urn,
    matching_pids,
    now_text,
    owned_process,
    parse,
    pid,
    send_step,
    valid_termination_fields,
)
from .policy import policy_allows, valid_utc
from .security import AuthenticationError, authenticate

DATA_FORMAT = "application/json"
DATASETS = ("nest-totals", "nest-locations")
TOKEN_LIFETIME_SECONDS = 300
STATE_TIMEOUT = 2


def process_body(process: dict[str, Any]) -> dict[str, Any]:
    return {
        "@context": CONTEXT,
        "@type": "TransferProcess",
        "consumerPid": process["consumer_pid"],
        "providerPid": process["provider_pid"],
        "state": process["state"],
    }


def transfer_error(
    status: int, reason: str, consumer_pid: Any = None, provider_pid: Any = None
) -> Response:
    if not is_uuid_urn(consumer_pid) or not is_uuid_urn(provider_pid):
        return Response(status_code=status)
    return JSONResponse(
        {
            "@context": CONTEXT,
            "@type": "TransferError",
            "consumerPid": consumer_pid,
            "providerPid": provider_pid,
            "code": str(status),
            "reason": [reason],
        },
        status_code=status,
    )


def load_datasets(root: Path) -> dict[str, Any]:
    return {
        "nest-totals": json.loads((root / "data" / "nest_totals.json").read_text()),
        "nest-locations": json.loads(
            (root / "data" / "nest_locations.json").read_text()
        ),
    }


def policy_denied_reason(offer: dict[str, Any], now) -> str:
    permissions = offer.get("permission") or [{}]
    permission = permissions[0] if isinstance(permissions[0], dict) else {}
    for constraint in permission.get("constraint", []):
        if isinstance(constraint, dict) and constraint.get("leftOperand") == "dateTime":
            cutoff = valid_utc(constraint.get("rightOperand"))
            if cutoff is not None and now > cutoff:
                return "policy expired"
    return "policy denied"


def token_digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def token_now(app: FastAPI) -> float:
    return app.state.token_clock().timestamp()


def data_address(app: FastAPI, provider_pid: str, token: str) -> dict[str, Any]:
    return {
        "@type": "DataAddress",
        "endpointType": "https",
        "endpoint": f"{app.state.config.base_url}/data/{provider_pid}",
        "endpointProperties": [
            {"@type": "EndpointProperty", "name": "authorization", "value": token}
        ],
    }


def extract_token(address: Any, expected_endpoint: str) -> str | None:
    if not isinstance(address, dict) or address.get("@type") != "DataAddress":
        return None
    endpoint_type = address.get("endpointType")
    if not isinstance(endpoint_type, str) or not endpoint_type:
        return None
    if address.get("endpoint") != expected_endpoint:
        return None
    properties = address.get("endpointProperties")
    if not isinstance(properties, list) or not properties:
        return None
    tokens = []
    for item in properties:
        if (
            not isinstance(item, dict)
            or item.get("@type") != "EndpointProperty"
            or not isinstance(item.get("name"), str)
            or not isinstance(item.get("value"), str)
        ):
            return None
        if item["name"] == "authorization":
            if not item["value"]:
                return None
            tokens.append(item["value"])
    return tokens[0] if len(tokens) == 1 else None


async def send_start(app: FastAPI, provider_pid: str) -> bool:
    database = app.state.database
    process = database.get_process(TRANSFER, provider_pid=provider_pid)
    if (
        not process
        or process["role"] != "provider"
        or process["state"] != "REQUESTED"
        or process["blocked"]
    ):
        return False
    token = secrets.token_urlsafe(32)
    expires = token_now(app) + TOKEN_LIFETIME_SECONDS
    if not database.set_transfer_token(provider_pid, token_digest(token), expires):
        return False
    return await send_step(
        app,
        provider_pid,
        role="provider",
        expected="REQUESTED",
        state="STARTED",
        message_type="TransferStartMessage",
        suffix="/start",
        event="transfer_started",
        detail="start ACK lost",
        extra=lambda _: {"dataAddress": data_address(app, provider_pid, token)},
        kind=TRANSFER,
        base_path="/dsp/transfers",
        block_expected=True,
    )


async def send_completion(app: FastAPI, provider_pid: str, *, role: str) -> bool:
    return await send_step(
        app,
        provider_pid,
        role=role,
        expected="STARTED",
        state="COMPLETED",
        message_type="TransferCompletionMessage",
        suffix="/completion",
        event="transfer_completed",
        detail="completion ACK lost",
        extra=lambda _: {},
        kind=TRANSFER,
        base_path="/dsp/transfers",
        block_expected=True,
    )


async def send_termination(app: FastAPI, provider_pid: str, *, role: str) -> bool:
    database = app.state.database
    process = database.get_process(TRANSFER, provider_pid=provider_pid)
    if process and process["role"] == role and not process["blocked"]:
        process = await asyncio.to_thread(
            database.wait_for_state,
            provider_pid,
            "REQUESTED",
            STATE_TIMEOUT,
            kind=TRANSFER,
        )
    if (
        process is None
        or process["role"] != role
        or process["state"] not in {"REQUESTED", "STARTED"}
        or process["blocked"]
    ):
        return False
    sent = await send_step(
        app,
        provider_pid,
        role=role,
        expected=process["state"],
        state="TERMINATED",
        message_type="TransferTerminationMessage",
        suffix="/termination",
        event="transfer_terminated",
        detail="termination ACK lost",
        extra=lambda _: {"reason": ["Transfer terminated"]},
        kind=TRANSFER,
        base_path="/dsp/transfers",
    )
    if not sent:
        database.block_transfer(provider_pid, now_text(app), "termination failed")
    return sent


async def complete(app: FastAPI, provider_pid: str) -> bool:
    return await send_completion(app, provider_pid, role="consumer")


async def terminate(app: FastAPI, provider_pid: str) -> bool:
    return await send_termination(app, provider_pid, role="consumer")


def register_transfer_routes(app: FastAPI) -> None:
    database: Database = app.state.database

    @app.post("/dsp/transfers/request")
    async def transfer_request(request: Request, tasks: BackgroundTasks) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        if app.state.config.participant_id != "ngo" or identity.id == "ngo":
            return Response(status_code=404)
        body = await parse(request)
        if body is None:
            return transfer_error(400, "Malformed JSON")
        consumer_pid = body.get("consumerPid")
        provider_pid = pid()
        registered_callback = app.state.trust[identity.id].callback_address
        if (
            not common_message(body, "TransferRequestMessage")
            or not is_uuid_urn(consumer_pid)
            or "providerPid" in body
            or "dataAddress" in body
            or body.get("callbackAddress")
            not in (registered_callback, registered_callback + "/")
            or not isinstance(body.get("format"), str)
            or not isinstance(body.get("agreementId"), str)
        ):
            return transfer_error(400, "Invalid transfer request", consumer_pid, provider_pid)
        if body["format"] != DATA_FORMAT:
            return transfer_error(400, "Unsupported format", consumer_pid, provider_pid)
        agreement_id = body["agreementId"]
        if not is_uuid_urn(agreement_id):
            return transfer_error(400, "Agreement not available", consumer_pid, provider_pid)
        negotiation = database.get_negotiation(agreement_id=agreement_id)
        if (
            negotiation
            and negotiation["role"] == "provider"
            and negotiation["peer"] == identity.id
            and negotiation["state"] == "VERIFIED"
            and not negotiation["blocked"]
        ):
            negotiation = await asyncio.to_thread(
                database.wait_for_state,
                negotiation["provider_pid"],
                "VERIFIED",
                kind=NEGOTIATION,
            )
        if (
            negotiation is None
            or negotiation["role"] != "provider"
            or negotiation["peer"] != identity.id
            or negotiation["state"] != "FINALIZED"
            or negotiation["blocked"]
            or not isinstance(negotiation.get("agreement"), dict)
        ):
            return transfer_error(400, "Agreement not available", consumer_pid, provider_pid)
        agreement = negotiation["agreement"]
        dataset = agreement.get("target")
        offer = negotiation.get("offer")
        if (
            dataset not in DATASETS
            or not isinstance(offer, dict)
            or offer.get("target") != dataset
            or not policy_allows(offer, app.state.trust[identity.id], app.state.clock())
        ):
            return transfer_error(400, "Agreement not available", consumer_pid, provider_pid)
        try:
            database.create_transfer(
                provider_pid,
                consumer_pid,
                "provider",
                identity.id,
                agreement_id,
            )
        except sqlite3.IntegrityError:
            return transfer_error(400, "Duplicate process ID", consumer_pid, provider_pid)
        stored = database.get_transfer(provider_pid=provider_pid)
        database.audit("transfer_requested", now_text(app), identity.id, provider_pid, dataset)
        tasks.add_task(send_start, app, provider_pid)
        return JSONResponse(process_body(stored), status_code=201)

    @app.get("/dsp/transfers/{path_pid}")
    async def transfer_get(path_pid: str, request: Request) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        role = "provider" if app.state.config.participant_id == "ngo" else "consumer"
        if role == "provider":
            process = owned_process(
                app, identity.id, role, provider_pid=path_pid, kind=TRANSFER
            )
        else:
            process = await bind_consumer_process(
                app,
                database,
                identity.id,
                owned_process(
                    app, identity.id, role, consumer_pid=path_pid, kind=TRANSFER
                ),
                kind=TRANSFER,
            )
        if process is None:
            return Response(status_code=404)
        return JSONResponse(process_body(process))

    @app.post("/dsp/transfers/{consumer_pid}/start")
    async def start(consumer_pid: str, request: Request) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        process = owned_process(
            app, identity.id, "consumer", consumer_pid=consumer_pid, kind=TRANSFER
        )
        if process is None:
            return Response(status_code=404)
        body = await parse(request)
        if body is None:
            return transfer_error(400, "Malformed JSON")
        process = await bind_consumer_process(
            app, database, identity.id, process, kind=TRANSFER
        )
        if process is None:
            return Response(status_code=404)
        if not common_message(body, "TransferStartMessage") or not matching_pids(
            body, process
        ):
            return transfer_error(
                400, "Invalid start message", consumer_pid, body.get("providerPid")
            )
        if process["state"] != "REQUESTED" or process["blocked"]:
            return transfer_error(
                400, "Illegal transition", consumer_pid, process["provider_pid"]
            )
        expected_endpoint = (
            f"{app.state.trust[process['peer']].base_url}/data/{process['provider_pid']}"
        )
        token = extract_token(body.get("dataAddress"), expected_endpoint)
        if token is None:
            return transfer_error(
                400, "Invalid data address", consumer_pid, process["provider_pid"]
            )
        provider_pid = process["provider_pid"]
        app.state.data_tokens.setdefault(provider_pid, token)
        if not database.transition(
            provider_pid,
            "REQUESTED",
            "STARTED",
            now_text(app),
            "transfer_started",
            kind=TRANSFER,
        ):
            return transfer_error(400, "Duplicate transition", consumer_pid, provider_pid)
        return Response(status_code=200)

    async def end(path_pid: str, request: Request, action: str) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        role = "provider" if app.state.config.participant_id == "ngo" else "consumer"
        process = owned_process(
            app,
            identity.id,
            role,
            provider_pid=path_pid if role == "provider" else None,
            consumer_pid=path_pid if role == "consumer" else None,
            kind=TRANSFER,
        )
        if process is None:
            return Response(status_code=404)
        body = await parse(request)
        if body is None:
            return transfer_error(400, "Malformed JSON")
        if role == "consumer":
            process = await bind_consumer_process(
                app, database, identity.id, process, kind=TRANSFER
            )
            if process is None:
                return Response(status_code=404)
        if action == "completion":
            valid = common_message(body, "TransferCompletionMessage") and matching_pids(
                body, process
            )
            reason = "Invalid completion"
            target = "COMPLETED"
            event = "transfer_completed"
            allowed = {"STARTED"}
        else:
            valid = (
                common_message(body, "TransferTerminationMessage")
                and matching_pids(body, process)
                and valid_termination_fields(body)
            )
            reason = "Invalid termination"
            target = "TERMINATED"
            event = "transfer_terminated"
            allowed = {"REQUESTED", "STARTED"}
        if not valid:
            return transfer_error(
                400, reason, body.get("consumerPid"), body.get("providerPid")
            )
        if (
            action == "completion"
            and process["state"] == "REQUESTED"
            and not process["blocked"]
        ):
            process = await asyncio.to_thread(
                database.wait_for_state,
                process["provider_pid"],
                "REQUESTED",
                STATE_TIMEOUT,
                kind=TRANSFER,
            )
            if process is None:
                return Response(status_code=404)
        if process["state"] not in allowed or process["blocked"]:
            return transfer_error(
                400,
                "Illegal transition",
                process["consumer_pid"],
                process["provider_pid"],
            )
        provider_pid = process["provider_pid"]
        if not database.transition(
            provider_pid,
            process["state"],
            target,
            now_text(app),
            event,
            kind=TRANSFER,
        ):
            return transfer_error(
                400, "Duplicate transition", process["consumer_pid"], provider_pid
            )
        return Response(status_code=200)

    @app.post("/dsp/transfers/{path_pid}/completion")
    async def completion(path_pid: str, request: Request) -> Response:
        return await end(path_pid, request, "completion")

    @app.post("/dsp/transfers/{path_pid}/termination")
    async def termination(path_pid: str, request: Request) -> Response:
        return await end(path_pid, request, "termination")

    @app.get("/data/{provider_pid}")
    async def data_read(provider_pid: str, request: Request) -> Response:
        try:
            identity = await authenticate(request)
        except AuthenticationError:
            database.audit(
                "data_read",
                now_text(app),
                None,
                provider_pid if is_uuid_urn(provider_pid) else None,
                "authentication failed",
            )
            return Response(status_code=404)
        peer = identity.id

        def deny(reason: str) -> Response:
            database.audit(
                "data_read",
                now_text(app),
                peer,
                provider_pid if is_uuid_urn(provider_pid) else None,
                reason,
            )
            return Response(status_code=404)

        token = request.headers.get("x-data-token")
        if not token:
            return deny("missing token")
        process = database.get_process(TRANSFER, provider_pid=provider_pid)
        if process is None or process["role"] != "provider":
            return deny("unknown transfer")
        if process["peer"] != peer:
            return deny("wrong caller")
        if process["state"] == "REQUESTED" and not process["blocked"]:
            process = await asyncio.to_thread(
                database.wait_for_state,
                provider_pid,
                "REQUESTED",
                STATE_TIMEOUT,
                kind=TRANSFER,
            )
            if process is None:
                return deny("unknown transfer")
        agreement_id = process["agreement_id"]
        negotiation = (
            database.get_negotiation(agreement_id=agreement_id)
            if agreement_id is not None
            else None
        )
        if (
            negotiation is None
            or negotiation["role"] != "provider"
            or negotiation["peer"] != peer
            or negotiation["state"] != "FINALIZED"
            or negotiation["blocked"]
            or not isinstance(negotiation.get("agreement"), dict)
        ):
            return deny("agreement not available")
        agreement = negotiation["agreement"]
        dataset = agreement.get("target")
        offer = negotiation.get("offer")
        if (
            dataset not in DATASETS
            or not isinstance(offer, dict)
            or offer.get("target") != dataset
        ):
            return deny("dataset not available")
        now = app.state.clock()
        if not policy_allows(offer, app.state.trust[peer], now):
            return deny(policy_denied_reason(offer, now))
        stored_hash = process.get("token_hash")
        expires = process.get("token_expires")
        if not stored_hash or not hmac.compare_digest(
            stored_hash, token_digest(token)
        ):
            return deny("invalid token")
        if expires is None or token_now(app) >= expires:
            return deny("token expired")
        if process["blocked"]:
            return deny("transfer blocked")
        if process["state"] == "REQUESTED":
            return deny("not started")
        if process["state"] != "STARTED":
            return deny(f"transfer {process['state'].lower()}")
        payload = (
            app.state.datasets.get(dataset)
            if app.state.config.participant_id == "ngo"
            else None
        )
        if payload is None:
            return deny("dataset not available")
        database.audit("data_read", now_text(app), peer, provider_pid, "allowed")
        return JSONResponse(payload)


async def transfer(app: FastAPI, agreement_id: str, http) -> dict:
    """Run a local consumer transfer request and confirm the provider start."""
    database = app.state.database
    consumer_pid = pid()
    pending_pid = f"{PENDING_PREFIX}{uuid.uuid4()}"
    database.create_transfer(
        pending_pid,
        consumer_pid,
        "consumer",
        "ngo",
        agreement_id,
    )
    body = {
        "@context": CONTEXT,
        "@type": "TransferRequestMessage",
        "consumerPid": consumer_pid,
        "callbackAddress": app.state.trust[app.state.config.participant_id].callback_address,
        "agreementId": agreement_id,
        "format": DATA_FORMAT,
    }
    try:
        response = await asyncio.wait_for(
            http.post(
                app.state.trust["ngo"].base_url + "/dsp/transfers/request",
                json=body,
                headers={"Authorization": f"Bearer {app.state.jwt.issue('ngo')}"},
                timeout=REQUEST_TIMEOUT,
                follow_redirects=False,
            ),
            timeout=REQUEST_TIMEOUT,
        )
    except Exception:
        database.block_transfer(
            pending_pid, now_text(app), "request ACK lost", expected="REQUESTED"
        )
        return database.get_transfer(provider_pid=pending_pid)
    if response.status_code != 201:
        database.block_transfer(
            pending_pid, now_text(app), "request refused", expected="REQUESTED"
        )
        return database.get_transfer(provider_pid=pending_pid)
    try:
        result = response.json()
    except (ValueError, RecursionError):
        result = None
    provider_pid = result.get("providerPid") if isinstance(result, dict) else None
    if (
        not isinstance(result, dict)
        or not common_message(result, "TransferProcess")
        or result.get("consumerPid") != consumer_pid
        or not is_uuid_urn(provider_pid)
        or result.get("state") != "REQUESTED"
    ):
        database.block_transfer(
            pending_pid, now_text(app), "invalid request ACK", expected="REQUESTED"
        )
        return database.get_transfer(provider_pid=pending_pid)
    try:
        database.bind_provider_pid(consumer_pid, provider_pid, kind=TRANSFER)
    except sqlite3.IntegrityError:
        database.block_transfer(
            pending_pid, now_text(app), "provider PID conflict", expected="REQUESTED"
        )
        return database.get_transfer(provider_pid=pending_pid)
    process = await asyncio.to_thread(
        database.wait_for_state,
        provider_pid,
        "REQUESTED",
        STATE_TIMEOUT,
        kind=TRANSFER,
    )
    if process is None:
        return database.get_transfer(consumer_pid=consumer_pid)
    if process["blocked"] or process["state"] != "STARTED":
        if not process["blocked"]:
            database.block_transfer(
                provider_pid, now_text(app), "start timeout", expected="REQUESTED"
            )
        return database.get_transfer(consumer_pid=consumer_pid)
    return database.get_transfer(provider_pid=provider_pid)


async def read(app: FastAPI, provider_pid: str, http):
    """Pull the dataset once, using the token kept in consumer memory."""
    database = app.state.database
    process = database.get_transfer(provider_pid=provider_pid)
    peer = process["peer"] if process else None
    if process is None or process["blocked"]:
        database.audit("data_read", now_text(app), peer, provider_pid, "not sent")
        return None
    headers = {"Authorization": f"Bearer {app.state.jwt.issue('ngo')}"}
    token = app.state.data_tokens.get(provider_pid)
    if token is not None:
        headers["X-Data-Token"] = token
    try:
        response = await asyncio.wait_for(
            http.get(
                app.state.trust["ngo"].base_url + f"/data/{provider_pid}",
                headers=headers,
                timeout=REQUEST_TIMEOUT,
                follow_redirects=False,
            ),
            timeout=REQUEST_TIMEOUT,
        )
    except Exception:
        database.audit("data_read", now_text(app), peer, provider_pid, "no reply")
        return None
    outcome = "allowed" if response.status_code == 200 else "refused"
    database.audit("data_read", now_text(app), peer, provider_pid, outcome)
    return response

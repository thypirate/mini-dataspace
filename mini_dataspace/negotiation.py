import asyncio
import sqlite3
import uuid
from collections.abc import Callable
from typing import Any

from fastapi import BackgroundTasks, FastAPI, Request, Response
from fastapi.responses import JSONResponse

from .catalog import CONTEXT
from .catalog import offer as catalog_offer
from .db import Database
from .policy import policy_allows, valid_utc
from .security import AuthenticationError, authenticate
from .transport import post_callback

PENDING_PREFIX = "urn:uuid:pending-"
REQUEST_TIMEOUT = 2
VERIFICATION_TIMEOUT = 2


def pid() -> str:
    return f"urn:uuid:{uuid.uuid4()}"


def is_uuid_urn(value: Any) -> bool:
    if not isinstance(value, str) or not value.startswith("urn:uuid:"):
        return False
    try:
        parsed = uuid.UUID(value[len("urn:uuid:") :])
    except ValueError:
        return False
    return value == f"urn:uuid:{parsed}"


def is_pending(provider_pid: str) -> bool:
    return provider_pid.startswith(PENDING_PREFIX)


def now_text(app: FastAPI) -> str:
    return app.state.clock().isoformat().replace("+00:00", "Z")


def process_body(process: dict[str, Any]) -> dict[str, Any]:
    return {
        "@context": CONTEXT,
        "@type": "ContractNegotiation",
        "consumerPid": process["consumer_pid"],
        "providerPid": process["provider_pid"],
        "state": process["state"],
    }


def negotiation_error(
    status: int, reason: str, consumer_pid: Any = None, provider_pid: Any = None
) -> Response:
    if not is_uuid_urn(consumer_pid) or not is_uuid_urn(provider_pid):
        return Response(status_code=status)
    return JSONResponse(
        {
            "@context": CONTEXT,
            "@type": "ContractNegotiationError",
            "consumerPid": consumer_pid,
            "providerPid": provider_pid,
            "code": str(status),
            "reason": [reason],
        },
        status_code=status,
    )


async def parse(request: Request) -> dict[str, Any] | None:
    try:
        body = await request.json()
    except (ValueError, RecursionError):
        return None
    return body if isinstance(body, dict) else None


def common_message(body: dict[str, Any], message_type: str) -> bool:
    return body.get("@context") == CONTEXT and body.get("@type") == message_type


def matching_pids(body: dict[str, Any], process: dict[str, Any]) -> bool:
    return (
        body.get("consumerPid") == process["consumer_pid"]
        and body.get("providerPid") == process["provider_pid"]
    )


def valid_termination_fields(body: dict[str, Any]) -> bool:
    if "code" in body and not isinstance(body["code"], str):
        return False
    if "reason" in body:
        reason = body["reason"]
        if not isinstance(reason, list) or not reason:
            return False
    return True


async def identity_or_error(request: Request):
    try:
        return await authenticate(request), None
    except AuthenticationError:
        return None, Response(status_code=401)


def owned_process(
    app: FastAPI,
    peer: str,
    role: str,
    provider_pid: str | None = None,
    consumer_pid: str | None = None,
    *,
    kind: str = "negotiation",
) -> dict[str, Any] | None:
    process = app.state.database.get_process(
        kind, provider_pid=provider_pid, consumer_pid=consumer_pid
    )
    if process and process["role"] == role and process["peer"] == peer:
        return process
    return None


async def bind_consumer_process(
    app: FastAPI,
    database: Database,
    peer: str,
    process: dict[str, Any] | None,
    *,
    kind: str = "negotiation",
) -> dict[str, Any] | None:
    if process is None or not is_pending(process["provider_pid"]):
        return process
    bound = await asyncio.to_thread(
        database.wait_for_provider_pid, process["consumer_pid"], kind=kind
    )
    if bound is None:
        return None
    return owned_process(
        app, peer, "consumer", consumer_pid=process["consumer_pid"], kind=kind
    )


async def send_step(
    app: FastAPI,
    provider_pid: str,
    *,
    role: str,
    expected: str,
    state: str,
    message_type: str,
    suffix: str,
    event: str,
    detail: str,
    extra: Callable[[dict[str, Any]], dict[str, Any]],
    kind: str = "negotiation",
    base_path: str = "/dsp/negotiations",
    block_expected: bool = False,
) -> bool:
    database = app.state.database
    process = database.get_process(kind, provider_pid=provider_pid)
    if (
        not process
        or process["role"] != role
        or process["state"] != expected
        or process["blocked"]
    ):
        return False
    body = {
        "@context": CONTEXT,
        "@type": message_type,
        "consumerPid": process["consumer_pid"],
        "providerPid": provider_pid,
        **extra(process),
    }
    receiver_pid = process["consumer_pid"] if role == "provider" else provider_pid
    path = f"{base_path}/{receiver_pid}{suffix}"
    if await post_callback(app, process["peer"], path, body):
        return database.transition(
            provider_pid, expected, state, now_text(app), event, kind=kind
        )
    database.block_process(
        provider_pid,
        now_text(app),
        detail,
        expected=expected if block_expected else None,
        kind=kind,
    )
    return False


async def send_agreement(app: FastAPI, provider_pid: str) -> None:
    sent = await send_step(
        app,
        provider_pid,
        role="provider",
        expected="REQUESTED",
        state="AGREED",
        message_type="ContractAgreementMessage",
        suffix="/agreement",
        event="negotiation_state",
        detail="agreement ACK lost",
        extra=lambda process: {"agreement": process["agreement"]},
    )
    if sent:
        database = app.state.database
        process = await asyncio.to_thread(
            database.wait_for_state, provider_pid, "AGREED", VERIFICATION_TIMEOUT
        )
        if process and process["state"] == "AGREED" and not process["blocked"]:
            database.block_negotiation(
                provider_pid,
                now_text(app),
                "verification timeout",
                expected="AGREED",
            )


async def send_verification(app: FastAPI, provider_pid: str) -> None:
    await send_step(
        app,
        provider_pid,
        role="consumer",
        expected="AGREED",
        state="VERIFIED",
        message_type="ContractAgreementVerificationMessage",
        suffix="/agreement/verification",
        event="negotiation_state",
        detail="verification ACK lost",
        extra=lambda _: {},
    )


async def send_finalized(app: FastAPI, provider_pid: str) -> None:
    await send_step(
        app,
        provider_pid,
        role="provider",
        expected="VERIFIED",
        state="FINALIZED",
        message_type="ContractNegotiationEventMessage",
        suffix="/events",
        event="negotiation_state",
        detail="finalized ACK lost",
        extra=lambda _: {"eventType": "FINALIZED"},
    )


async def send_termination(app: FastAPI, provider_pid: str) -> None:
    await send_step(
        app,
        provider_pid,
        role="provider",
        expected="REQUESTED",
        state="TERMINATED",
        message_type="ContractNegotiationTerminationMessage",
        suffix="/termination",
        event="negotiation_terminated",
        detail="termination ACK lost",
        extra=lambda _: {"reason": ["Policy denied"]},
    )


def valid_agreement(agreement: Any, process: dict[str, Any], peer: str, local: str) -> bool:
    if not isinstance(agreement, dict) or valid_utc(agreement.get("timestamp")) is None:
        return False
    expected_permissions = process["offer"]["permission"]
    return (
        is_uuid_urn(agreement.get("@id"))
        and agreement.get("@type") == "Agreement"
        and agreement.get("target") == process["offer"]["target"]
        and agreement.get("assigner") == peer
        and agreement.get("assignee") == local
        and agreement.get("permission") == expected_permissions
        and set(agreement)
        == {"@id", "@type", "target", "assigner", "assignee", "timestamp", "permission"}
    )


def register_negotiation_routes(app: FastAPI) -> None:
    database: Database = app.state.database

    @app.post("/dsp/negotiations/request")
    async def negotiation_request(request: Request, tasks: BackgroundTasks) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        if app.state.config.participant_id != "ngo" or identity.id == "ngo":
            return Response(status_code=404)
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
        consumer_pid = body.get("consumerPid")
        provider_pid = pid()
        registered_callback = app.state.trust[identity.id].callback_address
        if (
            not common_message(body, "ContractRequestMessage")
            or not is_uuid_urn(consumer_pid)
            or "providerPid" in body
            or body.get("callbackAddress")
            not in (registered_callback, registered_callback + "/")
        ):
            return negotiation_error(400, "Invalid request", consumer_pid, provider_pid)
        request_offer = body.get("offer")
        if not isinstance(request_offer, dict) or not isinstance(request_offer.get("target"), str):
            return negotiation_error(400, "Missing offer target", consumer_pid, provider_pid)
        target = request_offer["target"]
        if target not in {"nest-totals", "nest-locations"}:
            return negotiation_error(400, "Unknown offer", consumer_pid, provider_pid)
        expected = catalog_offer(
            f"urn:uuid:mini-dataspace-offer-{target}", target == "nest-locations"
        )
        offered_without_target = {k: v for k, v in request_offer.items() if k != "target"}
        if offered_without_target != expected:
            database.audit(
                "negotiation_refused", now_text(app), identity.id, consumer_pid, "Altered offer"
            )
            return negotiation_error(
                400, "Offer does not match catalog", consumer_pid, provider_pid
            )
        allowed = policy_allows(request_offer, app.state.trust[identity.id], app.state.clock())
        agreement = None
        if allowed:
            agreement = {
                **request_offer,
                "@id": pid(),
                "@type": "Agreement",
                "assigner": "ngo",
                "assignee": identity.id,
                "timestamp": now_text(app),
            }
        try:
            database.create_negotiation(
                provider_pid, consumer_pid, "provider", identity.id, request_offer, agreement
            )
        except sqlite3.IntegrityError:
            return negotiation_error(400, "Duplicate process ID", consumer_pid, provider_pid)
        stored = database.get_negotiation(provider_pid=provider_pid)
        if allowed:
            tasks.add_task(send_agreement, app, provider_pid)
        else:
            database.audit(
                "negotiation_refused", now_text(app), identity.id, provider_pid, "Policy denied"
            )
            tasks.add_task(send_termination, app, provider_pid)
        return JSONResponse(process_body(stored), status_code=201)

    @app.get("/dsp/negotiations/{path_pid}")
    async def negotiation_get(path_pid: str, request: Request) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        role = "provider" if app.state.config.participant_id == "ngo" else "consumer"
        if role == "provider":
            process = owned_process(app, identity.id, role, provider_pid=path_pid)
        else:
            process = await bind_consumer_process(
                app,
                database,
                identity.id,
                owned_process(app, identity.id, role, consumer_pid=path_pid),
            )
        if process is None:
            return Response(status_code=404)
        return JSONResponse(process_body(process))

    @app.post("/dsp/negotiations/{consumer_pid}/agreement")
    async def agreement(consumer_pid: str, request: Request, tasks: BackgroundTasks) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        process = owned_process(app, identity.id, "consumer", consumer_pid=consumer_pid)
        if process is None:
            return Response(status_code=404)
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
        process = await bind_consumer_process(app, database, identity.id, process)
        if process is None:
            return Response(status_code=404)
        if not common_message(body, "ContractAgreementMessage") or not matching_pids(body, process):
            return negotiation_error(
                400, "Invalid agreement message", consumer_pid, body.get("providerPid")
            )
        if process["state"] != "REQUESTED" or process["blocked"]:
            return negotiation_error(
                400, "Illegal transition", consumer_pid, process["provider_pid"]
            )
        if not valid_agreement(
            body.get("agreement"), process, identity.id, app.state.config.participant_id
        ):
            return negotiation_error(
                400, "Invalid agreement", consumer_pid, process["provider_pid"]
            )
        provider_pid = process["provider_pid"]
        try:
            changed = database.transition(
                provider_pid,
                "REQUESTED",
                "AGREED",
                now_text(app),
                "agreement_accepted",
                body["agreement"],
            )
        except sqlite3.IntegrityError:
            return negotiation_error(400, "Duplicate agreement ID", consumer_pid, provider_pid)
        if not changed:
            return negotiation_error(400, "Duplicate transition", consumer_pid, provider_pid)
        tasks.add_task(send_verification, app, provider_pid)
        return Response(status_code=200)

    @app.post("/dsp/negotiations/{provider_pid}/agreement/verification")
    async def verification(provider_pid: str, request: Request, tasks: BackgroundTasks) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        process = owned_process(app, identity.id, "provider", provider_pid=provider_pid)
        if process is None:
            return Response(status_code=404)
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
        if not common_message(body, "ContractAgreementVerificationMessage") or not matching_pids(
            body, process
        ):
            return negotiation_error(
                400, "Invalid verification", body.get("consumerPid"), provider_pid
            )
        if process["state"] == "REQUESTED" and not process["blocked"]:
            process = await asyncio.to_thread(database.wait_for_state, provider_pid, "REQUESTED")
            if process is None:
                return Response(status_code=404)
        if process["state"] != "AGREED" or process["blocked"]:
            return negotiation_error(
                400, "Illegal transition", process["consumer_pid"], provider_pid
            )
        if not database.transition(
            provider_pid, "AGREED", "VERIFIED", now_text(app), "agreement_verified"
        ):
            return negotiation_error(
                400, "Duplicate transition", process["consumer_pid"], provider_pid
            )
        tasks.add_task(send_finalized, app, provider_pid)
        return Response(status_code=200)

    @app.post("/dsp/negotiations/{consumer_pid}/events")
    async def event(consumer_pid: str, request: Request) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        process = owned_process(app, identity.id, "consumer", consumer_pid=consumer_pid)
        if process is None:
            return Response(status_code=404)
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
        process = await bind_consumer_process(app, database, identity.id, process)
        if process is None:
            return Response(status_code=404)
        if (
            not common_message(body, "ContractNegotiationEventMessage")
            or body.get("eventType") != "FINALIZED"
            or not matching_pids(body, process)
        ):
            return negotiation_error(400, "Invalid event", consumer_pid, body.get("providerPid"))
        if process["state"] == "AGREED" and not process["blocked"]:
            process = await asyncio.to_thread(
                database.wait_for_state, process["provider_pid"], "AGREED"
            )
            if process is None:
                return Response(status_code=404)
        if process["state"] != "VERIFIED" or process["blocked"]:
            return negotiation_error(
                400, "Illegal transition", consumer_pid, process["provider_pid"]
            )
        provider_pid = process["provider_pid"]
        if not database.transition(
            provider_pid, "VERIFIED", "FINALIZED", now_text(app), "negotiation_finalized"
        ):
            return negotiation_error(400, "Duplicate transition", consumer_pid, provider_pid)
        return Response(status_code=200)

    @app.post("/dsp/negotiations/{path_pid}/termination")
    async def termination(path_pid: str, request: Request) -> Response:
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
        )
        if process is None:
            return Response(status_code=404)
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
        if role == "consumer":
            process = await bind_consumer_process(app, database, identity.id, process)
            if process is None:
                return Response(status_code=404)
        if (
            not common_message(body, "ContractNegotiationTerminationMessage")
            or not matching_pids(body, process)
            or not valid_termination_fields(body)
        ):
            return negotiation_error(
                400,
                "Invalid termination",
                body.get("consumerPid"),
                body.get("providerPid"),
            )
        sender_role = "provider" if role == "consumer" else "consumer"
        if role == "consumer" and process["state"] == "AGREED" and not process["blocked"]:
            process = await asyncio.to_thread(
                database.wait_for_state, process["provider_pid"], "AGREED"
            )
            if process is None:
                return Response(status_code=404)
        allowed = {"consumer": {"REQUESTED", "AGREED"}, "provider": {"REQUESTED", "VERIFIED"}}
        if process["state"] not in allowed[sender_role] or process["blocked"]:
            return negotiation_error(
                400, "Illegal transition", process["consumer_pid"], process["provider_pid"]
            )
        provider_pid = process["provider_pid"]
        if not database.transition(
            provider_pid, process["state"], "TERMINATED", now_text(app), "negotiation_terminated"
        ):
            return negotiation_error(
                400, "Duplicate transition", process["consumer_pid"], provider_pid
            )
        return Response(status_code=200)


async def negotiate(app: FastAPI, request_offer: dict[str, Any], http) -> dict:
    """Run a local consumer negotiation; only connector messages use the network."""
    database = app.state.database
    consumer_pid = pid()
    pending_pid = f"{PENDING_PREFIX}{uuid.uuid4()}"
    database.create_negotiation(
        pending_pid, consumer_pid, "consumer", "ngo", request_offer
    )
    body = {
        "@context": CONTEXT,
        "@type": "ContractRequestMessage",
        "consumerPid": consumer_pid,
        "callbackAddress": app.state.trust[app.state.config.participant_id].callback_address,
        "offer": request_offer,
    }
    try:
        response = await asyncio.wait_for(
            http.post(
                app.state.trust["ngo"].base_url + "/dsp/negotiations/request",
                json=body,
                headers={"Authorization": f"Bearer {app.state.jwt.issue('ngo')}"},
                timeout=REQUEST_TIMEOUT,
                follow_redirects=False,
            ),
            timeout=REQUEST_TIMEOUT,
        )
    except Exception:
        database.block_negotiation(pending_pid, now_text(app), "request ACK lost")
        return database.get_negotiation(provider_pid=pending_pid)
    if response.status_code != 201:
        database.block_negotiation(pending_pid, now_text(app), "request refused")
        return database.get_negotiation(provider_pid=pending_pid)
    try:
        result = response.json()
    except (ValueError, RecursionError):
        result = None
    provider_pid = result.get("providerPid") if isinstance(result, dict) else None
    if (
        not isinstance(result, dict)
        or not common_message(result, "ContractNegotiation")
        or result.get("consumerPid") != consumer_pid
        or not is_uuid_urn(provider_pid)
        or result.get("state") != "REQUESTED"
    ):
        database.block_negotiation(pending_pid, now_text(app), "invalid request ACK")
        return database.get_negotiation(provider_pid=pending_pid)
    try:
        database.bind_provider_pid(consumer_pid, provider_pid)
    except sqlite3.IntegrityError:
        database.block_negotiation(pending_pid, now_text(app), "provider PID conflict")
        return database.get_negotiation(provider_pid=pending_pid)
    process = await asyncio.to_thread(database.wait_for_terminal, provider_pid)
    if process is None or process["state"] not in {"FINALIZED", "TERMINATED"}:
        database.block_negotiation(provider_pid, now_text(app), "negotiation timeout")
        process = database.get_negotiation(provider_pid=provider_pid)
    return process

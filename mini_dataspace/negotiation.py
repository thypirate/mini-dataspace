import asyncio
import json
import uuid
from typing import Any

from fastapi import BackgroundTasks, FastAPI, Request, Response
from fastapi.responses import JSONResponse

from .catalog import CONTEXT
from .catalog import offer as catalog_offer
from .db import Database
from .policy import policy_allows, valid_utc
from .security import AuthenticationError, authenticate
from .transport import post_callback


def pid() -> str:
    return f"urn:uuid:{uuid.uuid4()}"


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
    if not isinstance(consumer_pid, str) or not isinstance(provider_pid, str):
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
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    return body if isinstance(body, dict) else None


def common_message(body: dict[str, Any], message_type: str) -> bool:
    return body.get("@context") == CONTEXT and body.get("@type") == message_type


def matching_pids(body: dict[str, Any], process: dict[str, Any]) -> bool:
    return (
        body.get("consumerPid") == process["consumer_pid"]
        and body.get("providerPid") == process["provider_pid"]
    )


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
) -> dict[str, Any] | None:
    process = app.state.database.get_negotiation(provider_pid, consumer_pid)
    if process and process["role"] == role and process["peer"] == peer:
        return process
    return None


async def send_agreement(app: FastAPI, provider_pid: str) -> None:
    process = app.state.database.get_negotiation(provider_pid=provider_pid)
    if not process or process["state"] != "REQUESTED" or process["blocked"]:
        return
    agreement = process["agreement"]
    body = {
        "@context": CONTEXT,
        "@type": "ContractAgreementMessage",
        "consumerPid": process["consumer_pid"],
        "providerPid": provider_pid,
        "agreement": agreement,
    }
    path = f"/dsp/negotiations/{process['consumer_pid']}/agreement"
    if await post_callback(app, process["peer"], path, body):
        app.state.database.transition(
            provider_pid, "REQUESTED", "AGREED", now_text(app), "negotiation_state"
        )
    else:
        app.state.database.block_negotiation(provider_pid, now_text(app), "agreement ACK lost")


async def send_verification(app: FastAPI, provider_pid: str) -> None:
    process = app.state.database.get_negotiation(provider_pid=provider_pid)
    if not process or process["state"] != "AGREED" or process["blocked"]:
        return
    body = {
        "@context": CONTEXT,
        "@type": "ContractAgreementVerificationMessage",
        "consumerPid": process["consumer_pid"],
        "providerPid": provider_pid,
    }
    path = f"/dsp/negotiations/{provider_pid}/agreement/verification"
    if await post_callback(app, process["peer"], path, body):
        app.state.database.transition(
            provider_pid, "AGREED", "VERIFIED", now_text(app), "negotiation_state"
        )
    else:
        app.state.database.block_negotiation(provider_pid, now_text(app), "verification ACK lost")


async def send_finalized(app: FastAPI, provider_pid: str) -> None:
    process = app.state.database.get_negotiation(provider_pid=provider_pid)
    if not process or process["state"] != "VERIFIED" or process["blocked"]:
        return
    body = {
        "@context": CONTEXT,
        "@type": "ContractNegotiationEventMessage",
        "consumerPid": process["consumer_pid"],
        "providerPid": provider_pid,
        "eventType": "FINALIZED",
    }
    path = f"/dsp/negotiations/{process['consumer_pid']}/events"
    if await post_callback(app, process["peer"], path, body):
        app.state.database.transition(
            provider_pid, "VERIFIED", "FINALIZED", now_text(app), "negotiation_state"
        )
    else:
        app.state.database.block_negotiation(provider_pid, now_text(app), "finalized ACK lost")


async def send_termination(app: FastAPI, provider_pid: str, expected: str) -> None:
    process = app.state.database.get_negotiation(provider_pid=provider_pid)
    if not process or process["state"] != expected or process["blocked"]:
        return
    body = {
        "@context": CONTEXT,
        "@type": "ContractNegotiationTerminationMessage",
        "consumerPid": process["consumer_pid"],
        "providerPid": provider_pid,
        "reason": ["Policy denied"],
    }
    receiver_pid = (
        process["provider_pid"] if process["role"] == "consumer" else process["consumer_pid"]
    )
    path = f"/dsp/negotiations/{receiver_pid}/termination"
    if await post_callback(app, process["peer"], path, body):
        app.state.database.transition(
            provider_pid, expected, "TERMINATED", now_text(app), "negotiation_terminated"
        )
    else:
        app.state.database.block_negotiation(provider_pid, now_text(app), "termination ACK lost")


def valid_agreement(agreement: Any, process: dict[str, Any], peer: str, local: str) -> bool:
    if not isinstance(agreement, dict) or valid_utc(agreement.get("timestamp")) is None:
        return False
    expected_permissions = process["offer"]["permission"]
    return (
        isinstance(agreement.get("@id"), str)
        and agreement["@id"].startswith("urn:uuid:")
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
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
        consumer_pid = body.get("consumerPid")
        provider_pid = pid()
        if app.state.config.participant_id != "ngo" or identity.id == "ngo":
            return Response(status_code=404)
        if (
            not common_message(body, "ContractRequestMessage")
            or not isinstance(consumer_pid, str)
            or not consumer_pid.startswith("urn:uuid:")
            or "providerPid" in body
            or body.get("callbackAddress") != app.state.trust[identity.id].callback_address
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
        try:
            database.create_negotiation(
                provider_pid, consumer_pid, "provider", identity.id, request_offer
            )
        except Exception as error:
            if "UNIQUE" not in str(error):
                raise
            return negotiation_error(400, "Duplicate process ID", consumer_pid, provider_pid)
        stored = database.get_negotiation(provider_pid=provider_pid)
        if policy_allows(request_offer, app.state.trust[identity.id], app.state.clock()):
            agreement = {
                **request_offer,
                "@id": pid(),
                "@type": "Agreement",
                "assigner": "ngo",
                "assignee": identity.id,
                "timestamp": now_text(app),
            }
            with database.connect() as connection:
                connection.execute(
                    "UPDATE negotiations SET agreement_json = ? WHERE provider_pid = ?",
                    (json.dumps(agreement, sort_keys=True), provider_pid),
                )
            tasks.add_task(send_agreement, app, provider_pid)
        else:
            database.audit(
                "negotiation_refused", now_text(app), identity.id, provider_pid, "Policy denied"
            )
            tasks.add_task(send_termination, app, provider_pid, "REQUESTED")
        return JSONResponse(process_body(stored), status_code=201)

    async def get_process(request: Request, provider_pid: str, role: str) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        process = owned_process(app, identity.id, role, provider_pid=provider_pid)
        if process is None:
            return Response(status_code=404)
        return JSONResponse(process_body(process))

    @app.get("/dsp/negotiations/{path_pid}")
    async def negotiation_get(path_pid: str, request: Request) -> Response:
        role = "provider" if app.state.config.participant_id == "ngo" else "consumer"
        if role == "provider":
            return await get_process(request, path_pid, role)
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        process = owned_process(app, identity.id, role, consumer_pid=path_pid)
        if process is None:
            return Response(status_code=404)
        return JSONResponse(process_body(process))

    @app.post("/dsp/negotiations/{consumer_pid}/agreement")
    async def agreement(consumer_pid: str, request: Request, tasks: BackgroundTasks) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
        process = owned_process(app, identity.id, "consumer", consumer_pid=consumer_pid)
        if process is None:
            return Response(status_code=404)
        if process["provider_pid"].startswith("urn:uuid:pending-"):
            bound = await asyncio.to_thread(database.wait_for_provider_pid, consumer_pid)
            if bound is None:
                return Response(status_code=404)
            process = owned_process(app, identity.id, "consumer", consumer_pid=consumer_pid)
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
        if not database.transition(
            provider_pid,
            "REQUESTED",
            "AGREED",
            now_text(app),
            "agreement_accepted",
            body["agreement"],
        ):
            return negotiation_error(400, "Duplicate transition", consumer_pid, provider_pid)
        tasks.add_task(send_verification, app, provider_pid)
        return Response(status_code=200)

    @app.post("/dsp/negotiations/{provider_pid}/agreement/verification")
    async def verification(provider_pid: str, request: Request, tasks: BackgroundTasks) -> Response:
        identity, failure = await identity_or_error(request)
        if failure:
            return failure
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
        process = owned_process(app, identity.id, "provider", provider_pid=provider_pid)
        if process is None:
            return Response(status_code=404)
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
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
        process = owned_process(app, identity.id, "consumer", consumer_pid=consumer_pid)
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
        body = await parse(request)
        if body is None:
            return negotiation_error(400, "Malformed JSON")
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
        if role == "consumer" and process["provider_pid"].startswith("urn:uuid:pending-"):
            bound = await asyncio.to_thread(database.wait_for_provider_pid, path_pid)
            if bound is None:
                return Response(status_code=404)
            process = owned_process(app, identity.id, role, consumer_pid=path_pid)
            if process is None:
                return Response(status_code=404)
        if not common_message(body, "ContractNegotiationTerminationMessage") or not matching_pids(
            body, process
        ):
            return negotiation_error(
                400,
                "Invalid termination",
                body.get("consumerPid"),
                body.get("providerPid"),
            )
        sender_role = "provider" if role == "consumer" else "consumer"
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


async def negotiate(app: FastAPI, provider_base: str, request_offer: dict[str, Any], http) -> dict:
    """Run a local consumer negotiation; only connector messages use the network."""
    consumer_pid = pid()
    pending_pid = f"urn:uuid:pending-{uuid.uuid4()}"
    app.state.database.create_negotiation(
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
        response = await http.post(
            provider_base + "/dsp/negotiations/request",
            json=body,
            headers={"Authorization": f"Bearer {app.state.jwt.issue('ngo')}"},
        )
    except Exception:
        app.state.database.block_negotiation(pending_pid, now_text(app), "request ACK lost")
        return app.state.database.get_negotiation(provider_pid=pending_pid)
    if response.status_code != 201:
        app.state.database.block_negotiation(pending_pid, now_text(app), "request refused")
        return app.state.database.get_negotiation(provider_pid=pending_pid)
    result = response.json()
    provider_pid = result.get("providerPid")
    if (
        result.get("consumerPid") != consumer_pid
        or not isinstance(provider_pid, str)
        or result.get("state") != "REQUESTED"
    ):
        app.state.database.block_negotiation(pending_pid, now_text(app), "invalid request ACK")
        return app.state.database.get_negotiation(provider_pid=pending_pid)
    app.state.database.bind_provider_pid(consumer_pid, provider_pid)
    process = await asyncio.to_thread(app.state.database.wait_for_terminal, provider_pid)
    if process is None or process["state"] not in {"FINALIZED", "TERMINATED"}:
        app.state.database.block_negotiation(provider_pid, now_text(app), "negotiation timeout")
        process = app.state.database.get_negotiation(provider_pid=provider_pid)
    return process

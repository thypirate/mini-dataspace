import asyncio
import threading
import time
from copy import deepcopy

import httpx
from schema_support import load_registry, validator

from demo import run_connectors
from mini_dataspace.catalog import CONTEXT, offer
from mini_dataspace.config import BASE_URLS, ROOT
from mini_dataspace.negotiation import negotiate, now_text, pid
from mini_dataspace.transport import HTTPTransport


def request_offer(target: str) -> dict:
    result = offer(f"urn:uuid:mini-dataspace-offer-{target}", target == "nest-locations")
    result["target"] = target
    return result


class ControlledTransport:
    def __init__(self):
        self.real = HTTPTransport()
        self.gates: dict[str, asyncio.Event] = {}
        self.fail_types: set[str] = set()

    def gate(self, message_type: str) -> asyncio.Event:
        event = asyncio.Event()
        self.gates[message_type] = event
        return event

    async def post(self, url: str, body: dict, token: str) -> int:
        if body["@type"] in self.fail_types:
            return 500
        gate = self.gates.get(body["@type"])
        if gate is not None:
            await asyncio.wait_for(gate.wait(), timeout=2)
        return await self.real.post(url, body, token)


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
        transport = ControlledTransport()
        for app in apps.values():
            app.state.transport = transport
        async with httpx.AsyncClient(
            verify=str(ROOT / "certs" / "ca.pem"), timeout=5, follow_redirects=False
        ) as client:
            results = []
            for consumer, target in (
                ("university", "nest-totals"),
                ("university", "nest-locations"),
                ("tours", "nest-totals"),
            ):
                task = asyncio.create_task(
                    negotiate(apps[consumer], BASE_URLS["ngo"], request_offer(target), client)
                )
                if target == "nest-totals" and consumer == "university":
                    agreement_gate = transport.gate("ContractAgreementMessage")
                    while not apps["ngo"].state.database.negotiation_count():
                        await asyncio.sleep(0)
                    # Identify this request from the local consumer before releasing callbacks.
                    while not (pending := apps[consumer].state.database.latest_negotiation()):
                        await asyncio.sleep(0)
                    provider = apps["ngo"].state.database.get_negotiation(
                        consumer_pid=pending["consumer_pid"]
                    )
                    assert await get_pair(client, apps, provider) == "REQUESTED"
                    agreement_gate.set()
                    verification_gate = transport.gate("ContractAgreementVerificationMessage")
                    while apps["ngo"].state.database.get_negotiation(
                        provider_pid=provider["provider_pid"]
                    )["state"] != "AGREED":
                        await asyncio.sleep(0)
                    assert await get_pair(client, apps, provider) == "AGREED"
                    verification_gate.set()
                    final_gate = transport.gate("ContractNegotiationEventMessage")
                    while apps["ngo"].state.database.get_negotiation(
                        provider_pid=provider["provider_pid"]
                    )["state"] != "VERIFIED":
                        await asyncio.sleep(0)
                    assert await get_pair(client, apps, provider) == "VERIFIED"
                    final_gate.set()
                result = await asyncio.wait_for(task, timeout=5)
                assert result["state"] == "FINALIZED"
                assert await get_pair(client, apps, result) == "FINALIZED"
                results.append(result)

            refused = await negotiate(
                apps["tours"], BASE_URLS["ngo"], request_offer("nest-locations"), client
            )
            assert refused["state"] == "TERMINATED"
            assert await get_pair(client, apps, refused) == "TERMINATED"
            assert apps["ngo"].state.database.audit_count("negotiation_refused") == 1
            results.append(refused)
            assert [item["state"] for item in results].count("FINALIZED") == 3
            assert [item["state"] for item in results].count("TERMINATED") == 1
            validator("contract-request-message-schema.json", registry).validate(
                {
                    "@context": CONTEXT,
                    "@type": "ContractRequestMessage",
                    "consumerPid": pid(),
                    "callbackAddress": BASE_URLS["tours"],
                    "offer": request_offer("nest-totals"),
                }
            )


def test_three_finalized_pairs_and_only_tours_locations_terminated(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_three_negotiations(tmp_path), timeout=15))


async def run_fault_checks(database_dir) -> None:
    registry = load_registry()
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport()
        for app in apps.values():
            app.state.transport = transport
        async with httpx.AsyncClient(
            verify=str(ROOT / "certs" / "ca.pem"), timeout=5, follow_redirects=False
        ) as client:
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
            invalid_requests = []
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
                token = apps["university"].state.jwt.issue("ngo")
                response = await client.post(
                    provider_url,
                    json=body,
                    headers={"Authorization": f"Bearer {token}"},
                )
                invalid_requests.append(response)
                assert response.status_code == 400
                error_schema = validator("contract-negotiation-error-schema.json", registry)
                error_schema.validate(response.json())
            assert apps["ngo"].state.database.negotiation_count() == before

            process = await negotiate(
                apps["university"], BASE_URLS["ngo"], request_offer("nest-totals"), client
            )
            assert process["state"] == "FINALIZED"
            consumer_pid = process["consumer_pid"]
            provider_pid = process["provider_pid"]
            agreement = process["agreement"]
            base_message = {
                "@context": CONTEXT,
                "consumerPid": consumer_pid,
                "providerPid": provider_pid,
            }
            audit_before = apps["university"].state.database.audit_count()

            final_event = {
                **base_message,
                "@type": "ContractNegotiationEventMessage",
                "eventType": "FINALIZED",
            }
            wrong_sender = await client.post(
                f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/events",
                json=final_event,
                headers={"Authorization": f"Bearer {apps['tours'].state.jwt.issue('university')}"},
            )
            assert wrong_sender.status_code == 404
            assert not wrong_sender.content

            late_verification = await client.post(
                f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}/agreement/verification",
                json={**base_message, "@type": "ContractAgreementVerificationMessage"},
                headers={"Authorization": f"Bearer {apps['university'].state.jwt.issue('ngo')}"},
            )
            assert late_verification.status_code == 400
            validator("contract-negotiation-error-schema.json", registry).validate(
                late_verification.json()
            )

            duplicate_event = await client.post(
                f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/events",
                json=final_event,
                headers={"Authorization": f"Bearer {apps['ngo'].state.jwt.issue('university')}"},
            )
            assert duplicate_event.status_code == 400

            swapped = await client.post(
                f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/termination",
                json={
                    "@context": CONTEXT,
                    "@type": "ContractNegotiationTerminationMessage",
                    "consumerPid": provider_pid,
                    "providerPid": consumer_pid,
                },
                headers={"Authorization": f"Bearer {apps['ngo'].state.jwt.issue('university')}"},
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
                provider_pending, "REQUESTED", "AGREED", now_text(apps["university"]), "test_setup"
            )
            missing_verification = await client.post(
                f"{BASE_URLS['university']}/dsp/negotiations/{pending}/events",
                json={
                    "@context": CONTEXT,
                    "@type": "ContractNegotiationEventMessage",
                    "consumerPid": pending,
                    "providerPid": provider_pending,
                    "eventType": "FINALIZED",
                },
                headers={"Authorization": f"Bearer {apps['ngo'].state.jwt.issue('university')}"},
            )
            assert missing_verification.status_code == 400
            assert apps["university"].state.database.get_negotiation(
                provider_pid=provider_pending
            )["state"] == "AGREED"

            # Agreement timestamps and targets are mandatory even though IDs and state match.
            for changed in ("missing-timestamp", "wrong-target"):
                early = pid()
                early_provider = pid()
                apps["university"].state.database.create_negotiation(
                    early_provider, early, "consumer", "ngo", pending_offer
                )
                bad_agreement = deepcopy(agreement)
                if changed == "missing-timestamp":
                    del bad_agreement["timestamp"]
                else:
                    bad_agreement["target"] = "nest-locations"
                response = await client.post(
                    f"{BASE_URLS['university']}/dsp/negotiations/{early}/agreement",
                    json={
                        "@context": CONTEXT,
                        "@type": "ContractAgreementMessage",
                        "consumerPid": early,
                        "providerPid": early_provider,
                        "agreement": bad_agreement,
                    },
                    headers={
                        "Authorization": f"Bearer {apps['ngo'].state.jwt.issue('university')}"
                    },
                )
                assert response.status_code == 400
                assert apps["university"].state.database.get_negotiation(
                    provider_pid=early_provider
                )["state"] == "REQUESTED"

            # A lost ACK blocks the sender. A later call uses fresh PIDs and succeeds.
            transport.fail_types.add("ContractAgreementMessage")
            failed = await negotiate(
                apps["tours"], BASE_URLS["ngo"], request_offer("nest-totals"), client
            )
            assert failed["blocked"] == 1
            assert failed["state"] == "REQUESTED"
            failed_provider = apps["ngo"].state.database.get_negotiation(
                consumer_pid=failed["consumer_pid"]
            )
            assert failed_provider["blocked"] == 1
            assert apps["ngo"].state.database.audit_count("callback_failed") >= 1
            transport.fail_types.clear()
            fresh = await negotiate(
                apps["tours"], BASE_URLS["ngo"], request_offer("nest-totals"), client
            )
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
    offer_body = request_offer("nest-totals")
    with run_connectors(database_dir=database_dir) as apps:
        async with httpx.AsyncClient(
            verify=str(ROOT / "certs" / "ca.pem"), timeout=5, follow_redirects=False
        ) as client:
            university = apps["university"]
            udb = university.state.database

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
            token = apps["ngo"].state.jwt.issue("university")
            task = asyncio.create_task(
                client.post(
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/agreement",
                    json={
                        "@context": CONTEXT,
                        "@type": "ContractAgreementMessage",
                        "consumerPid": consumer_pid,
                        "providerPid": provider_pid,
                        "agreement": agreement,
                    },
                    headers={"Authorization": f"Bearer {token}"},
                )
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
            token = apps["ngo"].state.jwt.issue("university")
            task = asyncio.create_task(
                client.post(
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/termination",
                    json={
                        "@context": CONTEXT,
                        "@type": "ContractNegotiationTerminationMessage",
                        "consumerPid": consumer_pid,
                        "providerPid": provider_pid,
                    },
                    headers={"Authorization": f"Bearer {token}"},
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            udb.bind_provider_pid(consumer_pid, provider_pid)
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert udb.get_negotiation(provider_pid=provider_pid)["state"] == "TERMINATED"

            # Verification waits for the provider to save AGREED after its ACK.
            ndb = apps["ngo"].state.database
            provider_pid = pid()
            consumer_pid = pid()
            ndb.create_negotiation(provider_pid, consumer_pid, "provider", "university", offer_body)
            started = signal_when_waiting(ndb, "wait_for_state")
            token = apps["university"].state.jwt.issue("ngo")
            task = asyncio.create_task(
                client.post(
                    f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}/agreement/verification",
                    json={
                        "@context": CONTEXT,
                        "@type": "ContractAgreementVerificationMessage",
                        "consumerPid": consumer_pid,
                        "providerPid": provider_pid,
                    },
                    headers={"Authorization": f"Bearer {token}"},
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
            token = apps["ngo"].state.jwt.issue("university")
            task = asyncio.create_task(
                client.post(
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/events",
                    json={
                        "@context": CONTEXT,
                        "@type": "ContractNegotiationEventMessage",
                        "consumerPid": consumer_pid,
                        "providerPid": provider_pid,
                        "eventType": "FINALIZED",
                    },
                    headers={"Authorization": f"Bearer {token}"},
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            udb.transition(
                provider_pid, "AGREED", "VERIFIED", now_text(university), "test_setup"
            )
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert udb.get_negotiation(provider_pid=provider_pid)["state"] == "FINALIZED"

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
            verify=str(ROOT / "certs" / "ca.pem"), timeout=5, follow_redirects=False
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
                            provider_pid, "REQUESTED", "TERMINATED",
                            now_text(app), "test_setup"
                        )
                    elif state != "REQUESTED":
                        previous = "REQUESTED"
                        for next_state in ("AGREED", "VERIFIED", "FINALIZED"):
                            database.transition(
                                provider_pid, previous, next_state, now_text(app), "test_setup"
                            )
                            previous = next_state
                            if next_state == state:
                                break
                    path_pid = provider_pid if receiver_role == "provider" else consumer_pid
                    audit_before = database.audit_count()
                    token = apps[sender].state.jwt.issue(receiver)
                    response = await client.post(
                        f"{BASE_URLS[receiver]}/dsp/negotiations/{path_pid}/termination",
                        json={
                            "@context": CONTEXT,
                            "@type": "ContractNegotiationTerminationMessage",
                            "consumerPid": consumer_pid,
                            "providerPid": provider_pid,
                        },
                        headers={"Authorization": f"Bearer {token}"},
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
    asyncio.run(asyncio.wait_for(run_termination_matrix(tmp_path), timeout=20))

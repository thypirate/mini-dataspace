import asyncio
import secrets
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest
from jsonschema import ValidationError
from schema_support import load_registry, validator
from support import (
    ControlledTransport,
    FakeClient,
    ValidatingClient,
    message,
    post_as,
    request_offer,
    signal_when_waiting,
    wait_for,
)

from demo import run_connectors
from mini_dataspace import transfer
from mini_dataspace.catalog import CONTEXT, CUTOFF
from mini_dataspace.config import BASE_URLS
from mini_dataspace.negotiation import negotiate, now_text, pid
from mini_dataspace.transport import tls_context


def audit_rows(database) -> list[dict]:
    with database.connect() as connection:
        return [
            dict(row)
            for row in connection.execute("SELECT * FROM audit ORDER BY id").fetchall()
        ]


def last_data_read(database) -> dict:
    rows = [row for row in audit_rows(database) if row["event"] == "data_read"]
    assert rows
    return rows[-1]


def database_bytes(directory) -> bytes:
    return b"".join(path.read_bytes() for path in directory.glob("*.sqlite3*"))


def address_for(provider_pid: str, token: str) -> dict:
    return {
        "@type": "DataAddress",
        "endpointType": "https",
        "endpoint": f"{BASE_URLS['ngo']}/data/{provider_pid}",
        "endpointProperties": [
            {"@type": "EndpointProperty", "name": "authorization", "value": token}
        ],
    }


async def direct_read(client, apps, provider_pid: str, token: str):
    return await client.get(
        f"{BASE_URLS['ngo']}/data/{provider_pid}",
        headers={
            "Authorization": f"Bearer {apps['university'].state.jwt.issue('ngo')}",
            "X-Data-Token": token,
        },
    )


def data_request(consumer_pid: str, agreement_id: str, **changes) -> dict:
    body = {
        "@context": CONTEXT,
        "@type": "TransferRequestMessage",
        "consumerPid": consumer_pid,
        "callbackAddress": BASE_URLS["university"],
        "agreementId": agreement_id,
        "format": transfer.DATA_FORMAT,
    }
    body.update(changes)
    return body


async def get_transfer_pair(client, apps, process) -> str:
    if process["role"] == "provider":
        consumer = process["peer"]
    else:
        consumer = next(
            member
            for member in ("university", "tours")
            if apps[member].state.database.get_transfer(
                consumer_pid=process["consumer_pid"]
            )
        )
    provider_response = await client.get(
        f"{BASE_URLS['ngo']}/dsp/transfers/{process['provider_pid']}",
        headers={"Authorization": f"Bearer {apps[consumer].state.jwt.issue('ngo')}"},
    )
    consumer_response = await client.get(
        f"{BASE_URLS[consumer]}/dsp/transfers/{process['consumer_pid']}",
        headers={"Authorization": f"Bearer {apps['ngo'].state.jwt.issue(consumer)}"},
    )
    assert provider_response.status_code == 200, provider_response.text
    assert consumer_response.status_code == 200, consumer_response.text
    assert provider_response.json()["state"] == consumer_response.json()["state"]
    registry = load_registry()
    validator("transfer-process-schema.json", registry).validate(provider_response.json())
    validator("transfer-process-schema.json", registry).validate(consumer_response.json())
    return provider_response.json()["state"]


async def run_full_transfer(database_dir) -> None:
    registry = load_registry()
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        ndb = apps["ngo"].state.database
        udb = apps["university"].state.database
        async with httpx.AsyncClient(
            verify=tls_context(), timeout=5, follow_redirects=False
        ) as client:
            http = ValidatingClient(client, registry)
            negotiation_process = await negotiate(
                apps["university"], request_offer("nest-totals"), http
            )
            assert negotiation_process["state"] == "FINALIZED"
            agreement_id = negotiation_process["agreement"]["@id"]
            before_transfer = ndb.transfer_count()
            process = await transfer.transfer(apps["university"], agreement_id, http)
            assert process["state"] == "STARTED"
            assert process["blocked"] == 0
            provider_pid = process["provider_pid"]
            assert provider_pid != negotiation_process["provider_pid"]
            assert process["consumer_pid"] != negotiation_process["consumer_pid"]
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=provider_pid)["state"] == "STARTED",
            )
            assert ndb.transfer_count() == before_transfer + 1
            provider_row = ndb.get_transfer(provider_pid=provider_pid)
            assert provider_row["peer"] == "university"
            assert provider_row["token_hash"] and provider_row["token_expires"]
            token = apps["university"].state.data_tokens[provider_pid]
            assert token
            assert token not in str(provider_row)
            assert await get_transfer_pair(client, apps, provider_row) == "STARTED"
            assert "TransferStartMessage" in transport.seen_types

            before_c_reads = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], provider_pid, http)
            assert response.status_code == 200
            totals = response.json()
            assert totals["total"] == 21
            assert len(totals["results"]) == 21
            assert len({row["dataset_id"] for row in totals["results"]}) == 5
            assert all(
                row["source_section"]
                and row["spatial_scope"]
                and row["event_date"] is not None
                and "measurement_remarks" in row
                for row in totals["results"]
            )
            assert any("Turtle Foundation" in credit for credit in totals["credits"])
            assert any("TAOLA+ via Lusa" in credit for credit in totals["credits"])
            assert last_data_read(ndb)["detail"] == "allowed"
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "allowed"

            assert await transfer.complete(apps["university"], provider_pid) is True
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=provider_pid)["state"]
                == "COMPLETED",
            )
            assert (
                udb.get_transfer(provider_pid=provider_pid)["state"] == "COMPLETED"
            )
            assert await get_transfer_pair(client, apps, provider_row) == "COMPLETED"
            assert "TransferCompletionMessage" in transport.seen_types
            before_c_reads = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], provider_pid, http)
            assert response.status_code == 404
            assert not response.content
            assert last_data_read(ndb)["detail"] == "transfer completed"
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "refused"

            second = await transfer.transfer(apps["university"], agreement_id, http)
            assert second["state"] == "STARTED"
            assert second["consumer_pid"] != process["consumer_pid"]
            second_pid = second["provider_pid"]
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=second_pid)["state"]
                == "STARTED",
            )
            assert await transfer.terminate(apps["university"], second_pid) is True
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=second_pid)["state"]
                == "TERMINATED",
            )
            assert (
                udb.get_transfer(provider_pid=second_pid)["state"] == "TERMINATED"
            )
            assert (
                await get_transfer_pair(
                    client, apps, ndb.get_transfer(provider_pid=second_pid)
                )
                == "TERMINATED"
            )
            before_c_reads = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], second_pid, http)
            assert response.status_code == 404
            assert not response.content
            assert last_data_read(ndb)["detail"] == "transfer terminated"
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "refused"

            locations_negotiation = await negotiate(
                apps["university"], request_offer("nest-locations"), http
            )
            assert locations_negotiation["state"] == "FINALIZED"
            locations_transfer = await transfer.transfer(
                apps["university"],
                locations_negotiation["agreement"]["@id"],
                http,
            )
            assert locations_transfer["state"] == "STARTED"
            locations_pid = locations_transfer["provider_pid"]
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=locations_pid)["state"]
                == "STARTED",
            )
            before_c_reads = udb.audit_count("data_read")
            locations_response = await transfer.read(
                apps["university"], locations_pid, http
            )
            assert locations_response.status_code == 200
            locations = locations_response.json()
            assert len(locations["points"]) == 5
            assert all(point["synthetic"] is True for point in locations["points"])
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "allowed"
            assert await transfer.send_termination(
                apps["ngo"], locations_pid, role="provider"
            )
            await wait_for(
                udb,
                lambda: udb.get_transfer(provider_pid=locations_pid)["state"]
                == "TERMINATED",
            )
            assert (
                ndb.get_transfer(provider_pid=locations_pid)["state"] == "TERMINATED"
            )
            before_c_reads = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], locations_pid, http)
            assert response.status_code == 404
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "refused"

            before_count = ndb.transfer_count()
            before_audit = ndb.audit_count()
            duplicate = await post_as(
                client,
                apps["university"],
                "ngo",
                f"{BASE_URLS['ngo']}/dsp/transfers/request",
                data_request(process["consumer_pid"], agreement_id),
            )
            assert duplicate.status_code == 400
            validator("transfer-error-schema.json", registry).validate(duplicate.json())
            assert ndb.transfer_count() == before_count
            assert ndb.audit_count() == before_audit
            assert (
                ndb.get_transfer(consumer_pid=process["consumer_pid"])["provider_pid"]
                == provider_pid
            )

            tokens = list(apps["university"].state.data_tokens.values())
            for item in tokens:
                assert item.encode() not in database_bytes(database_dir)
                assert all(item not in str(row) for row in audit_rows(ndb))
            assert http.request_types.count("TransferRequestMessage") == 3


def test_full_transfer_read_complete_and_terminate(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_full_transfer(tmp_path), timeout=25))


async def run_transfer_faults(database_dir) -> None:
    registry = load_registry()
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        ndb = apps["ngo"].state.database
        udb = apps["university"].state.database
        error_schema = validator("transfer-error-schema.json", registry)
        negotiation_error_schema = validator(
            "contract-negotiation-error-schema.json", registry
        )
        async with httpx.AsyncClient(
            verify=tls_context(), timeout=5, follow_redirects=False
        ) as client:
            http = ValidatingClient(client, registry)
            request_url = f"{BASE_URLS['ngo']}/dsp/transfers/request"
            before_audit = ndb.audit_count()
            before_udb_audit = udb.audit_count()
            for url in (
                request_url,
                f"{BASE_URLS['university']}/dsp/transfers/{pid()}/start",
                f"{BASE_URLS['university']}/dsp/transfers/{pid()}/completion",
                f"{BASE_URLS['university']}/dsp/transfers/{pid()}/termination",
            ):
                response = await client.post(
                    url,
                    content=b"{broken",
                    headers={"Content-Type": "application/json"},
                )
                assert response.status_code == 401
                assert not response.content
            response = await client.get(f"{BASE_URLS['ngo']}/dsp/transfers/{pid()}")
            assert response.status_code == 401
            assert not response.content
            assert ndb.audit_count() == before_audit
            assert udb.audit_count() == before_udb_audit

            before_count = ndb.transfer_count()
            bad_pid_body = data_request("urn:uuid:x", pid())
            response = await post_as(
                client, apps["university"], "ngo", request_url, bad_pid_body
            )
            assert response.status_code == 400
            assert not response.content
            invalid_cases = [
                {"callbackAddress": "https://attacker.invalid"},
                {"callbackAddress": []},
                {"dataAddress": {}},
                {"providerPid": pid()},
                {"@type": "WrongMessage"},
                {"agreementId": []},
                {"format": "application/xml"},
            ]
            for changes in invalid_cases:
                body = data_request(pid(), pid(), **changes)
                response = await post_as(
                    client, apps["university"], "ngo", request_url, body
                )
                assert response.status_code == 400, changes
                error_schema.validate(response.json())
            assert ndb.transfer_count() == before_count
            assert ndb.audit_count() == before_audit

            university_negotiation = await negotiate(
                apps["university"], request_offer("nest-totals"), http
            )
            tours_negotiation = await negotiate(
                apps["tours"], request_offer("nest-totals"), http
            )
            assert university_negotiation["state"] == "FINALIZED"
            assert tours_negotiation["state"] == "FINALIZED"
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(
                    provider_pid=university_negotiation["provider_pid"]
                )["state"]
                == "FINALIZED",
            )
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(
                    provider_pid=tours_negotiation["provider_pid"]
                )["state"]
                == "FINALIZED",
            )
            university_agreement = university_negotiation["agreement"]["@id"]
            tours_agreement = tours_negotiation["agreement"]["@id"]

            blocked_agreement = {
                **request_offer("nest-totals"),
                "@id": pid(),
                "@type": "Agreement",
                "assigner": "ngo",
                "assignee": "university",
                "timestamp": now_text(apps["ngo"]),
            }
            blocked_negotiation = pid()
            ndb.create_negotiation(
                blocked_negotiation,
                pid(),
                "provider",
                "university",
                request_offer("nest-totals"),
                blocked_agreement,
            )
            ndb.block_negotiation(
                blocked_negotiation,
                now_text(apps["ngo"]),
                "test blocked",
                expected="REQUESTED",
            )
            unfinished_agreement = {
                **request_offer("nest-totals"),
                "@id": pid(),
                "@type": "Agreement",
                "assigner": "ngo",
                "assignee": "university",
                "timestamp": now_text(apps["ngo"]),
            }
            unfinished_negotiation = pid()
            ndb.create_negotiation(
                unfinished_negotiation,
                pid(),
                "provider",
                "university",
                request_offer("nest-totals"),
                unfinished_agreement,
            )
            ndb.transition(
                unfinished_negotiation,
                "REQUESTED",
                "AGREED",
                now_text(apps["ngo"]),
                "test_setup",
            )
            before_count = ndb.transfer_count()
            before_refusal_audit = ndb.audit_count()
            refusal_cases = [
                (apps["university"], "university", pid()),
                (apps["university"], "university", tours_agreement),
                (apps["tours"], "tours", university_agreement),
                (apps["university"], "university", blocked_agreement["@id"]),
                (apps["university"], "university", unfinished_agreement["@id"]),
            ]
            for sender, member, agreement in refusal_cases:
                body = data_request(pid(), agreement)
                body["callbackAddress"] = BASE_URLS[member]
                response = await post_as(client, sender, "ngo", request_url, body)
                assert response.status_code == 400
                error_schema.validate(response.json())
                assert response.json()["reason"] == ["Agreement not available"]
            assert ndb.transfer_count() == before_count
            assert ndb.audit_count() == before_refusal_audit
            response = await post_as(
                client,
                apps["university"],
                "ngo",
                request_url,
                data_request(pid(), university_agreement, format="application/xml"),
            )
            assert response.status_code == 400
            error_schema.validate(response.json())
            assert response.json()["reason"] == ["Unsupported format"]
            assert ndb.transfer_count() == before_count
            assert ndb.audit_count() == before_refusal_audit

            termination_schema = validator(
                "transfer-termination-message-schema.json", registry
            )
            sample_termination = message(
                "TransferTerminationMessage", pid(), pid(), reason=["Done"]
            )
            termination_schema.validate(sample_termination)
            sample_error = {
                "@context": CONTEXT,
                "@type": "TransferError",
                "consumerPid": pid(),
                "providerPid": pid(),
                "code": "400",
                "reason": ["bad"],
            }
            error_schema.validate(sample_error)
            for field in ("consumerPid", "providerPid"):
                missing = {
                    key: value
                    for key, value in sample_termination.items()
                    if key != field
                }
                with pytest.raises(ValidationError):
                    termination_schema.validate(missing)
                missing = {
                    key: value for key, value in sample_error.items() if key != field
                }
                with pytest.raises(ValidationError):
                    error_schema.validate(missing)

            waiting_agreement = {
                **request_offer("nest-totals"),
                "@id": pid(),
                "@type": "Agreement",
                "assigner": "ngo",
                "assignee": "university",
                "timestamp": now_text(apps["ngo"]),
            }
            waiting_provider_pid = pid()
            ndb.create_negotiation(
                waiting_provider_pid,
                pid(),
                "provider",
                "university",
                request_offer("nest-totals"),
                waiting_agreement,
            )
            ndb.transition(
                waiting_provider_pid,
                "REQUESTED",
                "AGREED",
                now_text(apps["ngo"]),
                "test_setup",
            )
            ndb.transition(
                waiting_provider_pid,
                "AGREED",
                "VERIFIED",
                now_text(apps["ngo"]),
                "test_setup",
            )
            started = signal_when_waiting(ndb, "wait_for_state")
            task = asyncio.create_task(
                post_as(
                    client,
                    apps["university"],
                    "ngo",
                    request_url,
                    data_request(pid(), waiting_agreement["@id"]),
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            ndb.transition(
                waiting_provider_pid,
                "VERIFIED",
                "FINALIZED",
                now_text(apps["ngo"]),
                "test_setup",
            )
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 201
            validator("transfer-process-schema.json", registry).validate(
                response.json()
            )
            unknown_pid = response.json()["providerPid"]
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=unknown_pid)["blocked"]
                == 1,
            )

            process = await transfer.transfer(
                apps["university"], university_agreement, http
            )
            assert process["state"] == "STARTED"
            provider_pid = process["provider_pid"]
            consumer_pid = process["consumer_pid"]
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=provider_pid)["state"]
                == "STARTED",
            )
            token = apps["university"].state.data_tokens[provider_pid]

            before_ndb_audit = ndb.audit_count()
            before_udb_audit = udb.audit_count()
            outsider_requests = [
                (
                    "GET",
                    f"{BASE_URLS['ngo']}/dsp/transfers/{provider_pid}",
                    "ngo",
                ),
                (
                    "GET",
                    f"{BASE_URLS['university']}/dsp/transfers/{consumer_pid}",
                    "university",
                ),
            ]
            for _method, url, audience in outsider_requests:
                response = await client.get(
                    url,
                    headers={
                        "Authorization": f"Bearer {apps['tours'].state.jwt.issue(audience)}"
                    },
                )
                assert response.status_code == 404
                assert not response.content
            outsider_posts = [
                (
                    f"{BASE_URLS['university']}/dsp/transfers/{consumer_pid}/start",
                    "university",
                    message(
                        "TransferStartMessage",
                        consumer_pid,
                        provider_pid,
                        dataAddress=address_for(provider_pid, token),
                    ),
                ),
                (
                    f"{BASE_URLS['ngo']}/dsp/transfers/{provider_pid}/completion",
                    "ngo",
                    message("TransferCompletionMessage", consumer_pid, provider_pid),
                ),
                (
                    f"{BASE_URLS['university']}/dsp/transfers/{consumer_pid}"
                    "/termination",
                    "university",
                    message(
                        "TransferTerminationMessage",
                        consumer_pid,
                        provider_pid,
                        reason=["Stop"],
                    ),
                ),
            ]
            for url, audience, body in outsider_posts:
                response = await post_as(
                    client, apps["tours"], audience, url, body
                )
                assert response.status_code == 404
                assert not response.content
            assert ndb.audit_count() == before_ndb_audit
            assert udb.audit_count() == before_udb_audit

            swapped = await post_as(
                client,
                apps["university"],
                "ngo",
                f"{BASE_URLS['ngo']}/dsp/transfers/{provider_pid}/completion",
                message("TransferCompletionMessage", provider_pid, consumer_pid),
            )
            assert swapped.status_code == 400
            error_schema.validate(swapped.json())
            assert (
                ndb.get_transfer(provider_pid=provider_pid)["state"] == "STARTED"
            )
            assert ndb.audit_count() == before_ndb_audit

            malformed = await client.post(
                f"{BASE_URLS['ngo']}/dsp/transfers/{provider_pid}/completion",
                content=b'{"a":' * 2000 + b"1" + b"}" * 2000,
                headers={
                    "Authorization": f"Bearer {apps['university'].state.jwt.issue('ngo')}",
                    "Content-Type": "application/json",
                },
            )
            assert malformed.status_code == 400
            assert not malformed.content
            for bad in ("empty-reason", "reason-not-list", "code-not-string"):
                body = message(
                    "TransferTerminationMessage", consumer_pid, provider_pid
                )
                if bad == "empty-reason":
                    body["reason"] = []
                elif bad == "reason-not-list":
                    body["reason"] = "no"
                else:
                    body["code"] = 1
                response = await post_as(
                    client,
                    apps["university"],
                    "ngo",
                    f"{BASE_URLS['ngo']}/dsp/transfers/{provider_pid}/termination",
                    body,
                )
                assert response.status_code == 400, bad
                error_schema.validate(response.json())
            assert (
                ndb.get_transfer(provider_pid=provider_pid)["state"] == "STARTED"
            )
            assert ndb.audit_count() == before_ndb_audit

            negotiation_provider_pid = university_negotiation["provider_pid"]
            negotiation_consumer_pid = university_negotiation["consumer_pid"]
            kind_checks = [
                (
                    "GET",
                    f"{BASE_URLS['ngo']}/dsp/negotiations/{provider_pid}",
                    "university",
                    "ngo",
                ),
                (
                    "GET",
                    f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}",
                    "ngo",
                    "university",
                ),
                (
                    "GET",
                    f"{BASE_URLS['ngo']}/dsp/transfers/{negotiation_provider_pid}",
                    "university",
                    "ngo",
                ),
                (
                    "GET",
                    f"{BASE_URLS['university']}/dsp/transfers/{negotiation_consumer_pid}",
                    "ngo",
                    "university",
                ),
            ]
            for _, url, issuer, audience in kind_checks:
                app = apps[issuer]
                response = await client.get(
                    url,
                    headers={
                        "Authorization": f"Bearer {app.state.jwt.issue(audience)}"
                    },
                )
                assert response.status_code == 404
                assert not response.content
            cross_post = await post_as(
                client,
                apps["ngo"],
                "university",
                f"{BASE_URLS['university']}/dsp/negotiations/{consumer_pid}/agreement",
                message("ContractAgreementMessage", consumer_pid, provider_pid),
            )
            assert cross_post.status_code == 404
            assert not cross_post.content

            shared_agreement = {
                **request_offer("nest-totals"),
                "@id": pid(),
                "@type": "Agreement",
                "assigner": "ngo",
                "assignee": "university",
                "timestamp": now_text(apps["ngo"]),
            }
            first_provider, first_consumer = pid(), pid()
            second_provider, second_consumer = pid(), pid()
            udb.create_negotiation(
                first_provider,
                first_consumer,
                "consumer",
                "ngo",
                request_offer("nest-totals"),
            )
            udb.create_negotiation(
                second_provider,
                second_consumer,
                "consumer",
                "ngo",
                request_offer("nest-totals"),
            )
            first_agreement = await post_as(
                client,
                apps["ngo"],
                "university",
                f"{BASE_URLS['university']}/dsp/negotiations/{first_consumer}"
                "/agreement",
                message(
                    "ContractAgreementMessage",
                    first_consumer,
                    first_provider,
                    agreement=shared_agreement,
                ),
            )
            assert first_agreement.status_code == 200
            reused_agreement = await post_as(
                client,
                apps["ngo"],
                "university",
                f"{BASE_URLS['university']}/dsp/negotiations/{second_consumer}"
                "/agreement",
                message(
                    "ContractAgreementMessage",
                    second_consumer,
                    second_provider,
                    agreement=shared_agreement,
                ),
            )
            assert reused_agreement.status_code == 400
            negotiation_error_schema.validate(reused_agreement.json())
            assert (
                udb.get_negotiation(provider_pid=second_provider)["state"]
                == "REQUESTED"
            )

            reads = [
                (
                    {"X-Data-Token": token},
                    None,
                    "authentication failed",
                    404,
                ),
                (
                    {},
                    apps["university"],
                    "missing token",
                    404,
                ),
                (
                    {"X-Data-Token": "token"},
                    apps["university"],
                    "unknown transfer",
                    404,
                    pid(),
                ),
                (
                    {"X-Data-Token": token},
                    apps["tours"],
                    "wrong caller",
                    404,
                ),
                (
                    {"X-Data-Token": "wrong-token"},
                    apps["university"],
                    "invalid token",
                    404,
                ),
                (
                    {"X-Data-Token": token},
                    apps["university"],
                    "allowed",
                    200,
                ),
            ]
            for case in reads:
                headers, issuer, reason, status = case[:4]
                target_pid = case[4] if len(case) > 4 else provider_pid
                if issuer is not None:
                    headers = {
                        **headers,
                        "Authorization": f"Bearer {issuer.state.jwt.issue('ngo')}",
                    }
                before_reads = ndb.audit_count("data_read")
                response = await client.get(
                    f"{BASE_URLS['ngo']}/data/{target_pid}", headers=headers
                )
                assert response.status_code == status, reason
                if status == 404:
                    assert not response.content, reason
                else:
                    assert response.json()["total"] == 21
                assert ndb.audit_count("data_read") == before_reads + 1
                assert last_data_read(ndb)["detail"] == reason
            assert all(token not in str(row) for row in audit_rows(ndb))
            assert token.encode() not in database_bytes(database_dir)

            before_count = ndb.transfer_count()
            before_audit = ndb.audit_count()
            duplicate = await post_as(
                client,
                apps["university"],
                "ngo",
                request_url,
                data_request(consumer_pid, university_agreement),
            )
            assert duplicate.status_code == 400
            error_schema.validate(duplicate.json())
            assert ndb.transfer_count() == before_count
            assert ndb.audit_count() == before_audit


def test_transfer_faults_ownership_and_audit(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_transfer_faults(tmp_path), timeout=30))


async def run_early_and_lost(database_dir, monkeypatch) -> None:
    registry = load_registry()
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        ndb = apps["ngo"].state.database
        udb = apps["university"].state.database
        async with httpx.AsyncClient(
            verify=tls_context(), timeout=5, follow_redirects=False
        ) as client:
            http = ValidatingClient(client, registry)
            negotiation_process = await negotiate(
                apps["university"], request_offer("nest-totals"), http
            )
            assert negotiation_process["state"] == "FINALIZED"
            agreement_id = negotiation_process["agreement"]["@id"]
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(
                    provider_pid=negotiation_process["provider_pid"]
                )["state"]
                == "FINALIZED",
            )

            before_failed = ndb.audit_count("callback_failed")
            transport.drop_reply_types = {"TransferStartMessage"}
            failed = await transfer.transfer(
                apps["university"], agreement_id, http
            )
            provider_pid = failed["provider_pid"]
            assert failed["state"] == "STARTED"
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=provider_pid)["blocked"] == 1,
            )
            provider_row = ndb.get_transfer(provider_pid=provider_pid)
            assert provider_row["state"] == "REQUESTED"
            assert ndb.audit_count("callback_failed") == before_failed + 1
            assert apps["university"].state.data_tokens.get(provider_pid)
            before_c_reads = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], provider_pid, http)
            assert response.status_code == 404
            assert not response.content
            assert last_data_read(ndb)["detail"] == "transfer blocked"
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "refused"
            transport.drop_reply_types.clear()

            fresh = await transfer.transfer(apps["university"], agreement_id, http)
            fresh_pid = fresh["provider_pid"]
            assert fresh["state"] == "STARTED"
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=fresh_pid)["state"]
                == "STARTED",
            )
            before_c_reads = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], fresh_pid, http)
            assert response.status_code == 200
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "allowed"

            before_failed = udb.audit_count("callback_failed")
            transport.drop_reply_types = {"TransferCompletionMessage"}
            assert await transfer.complete(apps["university"], fresh_pid) is False
            await wait_for(
                udb,
                lambda: udb.get_transfer(provider_pid=fresh_pid)["blocked"] == 1,
            )
            assert udb.get_transfer(provider_pid=fresh_pid)["state"] == "STARTED"
            assert (
                ndb.get_transfer(provider_pid=fresh_pid)["state"] == "COMPLETED"
            )
            assert udb.audit_count("callback_failed") == before_failed + 1
            token = apps["university"].state.data_tokens[fresh_pid]
            before_p_reads = ndb.audit_count("data_read")
            response = await direct_read(client, apps, fresh_pid, token)
            assert response.status_code == 404
            assert not response.content
            assert ndb.audit_count("data_read") == before_p_reads + 1
            assert last_data_read(ndb)["detail"] == "transfer completed"
            before_p_reads = ndb.audit_count("data_read")
            before_c_reads = udb.audit_count("data_read")
            assert await transfer.read(apps["university"], fresh_pid, http) is None
            assert ndb.audit_count("data_read") == before_p_reads
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "not sent"
            transport.drop_reply_types.clear()

            terminated = await transfer.transfer(
                apps["university"], agreement_id, http
            )
            terminated_pid = terminated["provider_pid"]
            assert terminated["state"] == "STARTED"
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=terminated_pid)["state"]
                == "STARTED",
            )
            before_failed = udb.audit_count("callback_failed")
            transport.drop_reply_types = {"TransferTerminationMessage"}
            assert await transfer.terminate(
                apps["university"], terminated_pid
            ) is False
            await wait_for(
                udb,
                lambda: udb.get_transfer(provider_pid=terminated_pid)["blocked"]
                == 1,
            )
            assert udb.get_transfer(provider_pid=terminated_pid)["state"] == "STARTED"
            assert (
                ndb.get_transfer(provider_pid=terminated_pid)["state"]
                == "TERMINATED"
            )
            assert udb.audit_count("callback_failed") == before_failed + 1
            terminated_token = apps["university"].state.data_tokens[terminated_pid]
            before_p_reads = ndb.audit_count("data_read")
            response = await direct_read(
                client, apps, terminated_pid, terminated_token
            )
            assert response.status_code == 404
            assert not response.content
            assert ndb.audit_count("data_read") == before_p_reads + 1
            assert last_data_read(ndb)["detail"] == "transfer terminated"
            before_p_reads = ndb.audit_count("data_read")
            before_c_reads = udb.audit_count("data_read")
            assert await transfer.read(
                apps["university"], terminated_pid, http
            ) is None
            assert ndb.audit_count("data_read") == before_p_reads
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "not sent"
            transport.drop_reply_types.clear()

            for message_type, send, label in (
                ("TransferCompletionMessage", transfer.complete, "completion"),
                ("TransferTerminationMessage", transfer.terminate, "termination"),
            ):
                missing = await transfer.transfer(
                    apps["university"], agreement_id, http
                )
                missing_pid = missing["provider_pid"]
                assert missing["state"] == "STARTED", label
                await wait_for(
                    ndb,
                    lambda target=missing_pid: ndb.get_transfer(
                        provider_pid=target
                    )["state"]
                    == "STARTED",
                )
                before_failed = udb.audit_count("callback_failed")
                transport.fail_types = {message_type}
                try:
                    assert await send(
                        apps["university"], missing_pid
                    ) is False, label
                finally:
                    transport.fail_types.clear()
                await wait_for(
                    udb,
                    lambda target=missing_pid: udb.get_transfer(
                        provider_pid=target
                    )["blocked"]
                    == 1,
                )
                provider_row = ndb.get_transfer(provider_pid=missing_pid)
                assert provider_row["state"] == "STARTED", label
                assert provider_row["blocked"] == 0, label
                assert udb.get_transfer(provider_pid=missing_pid)["blocked"] == 1
                assert udb.audit_count("callback_failed") == before_failed + 1
                before_p_reads = ndb.audit_count("data_read")
                before_c_reads = udb.audit_count("data_read")
                assert await transfer.read(
                    apps["university"], missing_pid, http
                ) is None, label
                assert ndb.audit_count("data_read") == before_p_reads
                assert udb.audit_count("data_read") == before_c_reads + 1
                assert last_data_read(udb)["detail"] == "not sent"

            for drop_ack in (False, True):
                provider, consumer = pid(), pid()
                ndb.create_transfer(
                    provider, consumer, "provider", "university", agreement_id,
                )
                udb.create_transfer(
                    provider, consumer, "consumer", "ngo", agreement_id,
                )
                udb.transition(
                    provider, "REQUESTED", "STARTED",
                    now_text(apps["university"]), "test_setup", kind="transfer",
                )
                switch_token = secrets.token_urlsafe(24)
                ndb.set_transfer_token(
                    provider, transfer.token_digest(switch_token),
                    apps["ngo"].state.token_clock().timestamp() + 300,
                )
                apps["university"].state.data_tokens[provider] = switch_token
                gate = transport.gate("TransferTerminationMessage")
                if drop_ack:
                    transport.drop_reply_types = {"TransferTerminationMessage"}
                started = signal_when_waiting(ndb, "wait_for_state")
                task = asyncio.create_task(
                    transfer.send_termination(
                        apps["ngo"], provider, role="provider"
                    )
                )
                assert await asyncio.to_thread(started.wait, 1)
                assert ndb.transition(
                    provider, "REQUESTED", "STARTED",
                    now_text(apps["ngo"]), "test_setup", kind="transfer",
                )
                gate.set()
                await asyncio.wait_for(task, timeout=3)
                transport.gates.clear()
                transport.drop_reply_types.clear()
                response = await direct_read(
                    client, apps, provider, switch_token
                )
                assert response.status_code == 404, drop_ack
                assert not response.content
                assert last_data_read(ndb)["detail"] == (
                    "transfer blocked" if drop_ack else "transfer terminated"
                )

            original_timeout = transfer.STATE_TIMEOUT
            transfer.STATE_TIMEOUT = 0.2
            try:
                provider, consumer = pid(), pid()
                ndb.create_transfer(
                    provider, consumer, "provider", "university", agreement_id,
                )
                udb.create_transfer(
                    provider, consumer, "consumer", "ngo", agreement_id,
                )
                udb.transition(
                    provider, "REQUESTED", "STARTED",
                    now_text(apps["university"]), "test_setup", kind="transfer",
                )
                switch_token = secrets.token_urlsafe(24)
                ndb.set_transfer_token(
                    provider, transfer.token_digest(switch_token),
                    apps["ngo"].state.token_clock().timestamp() + 300,
                )
                apps["university"].state.data_tokens[provider] = switch_token
                gate = transport.gate("TransferTerminationMessage")
                seen = transport.on_seen("TransferTerminationMessage")
                task = asyncio.create_task(
                    transfer.send_termination(
                        apps["ngo"], provider, role="provider"
                    )
                )
                await asyncio.wait_for(seen.wait(), timeout=3)
                assert ndb.transition(
                    provider, "REQUESTED", "STARTED",
                    now_text(apps["ngo"]), "test_setup", kind="transfer",
                )
                gate.set()
                assert await asyncio.wait_for(task, timeout=3) is False
                transport.gates.clear()
                provider_row = ndb.get_transfer(provider_pid=provider)
                assert provider_row["state"] == "STARTED"
                assert provider_row["blocked"] == 1
                assert (
                    udb.get_transfer(provider_pid=provider)["state"]
                    == "TERMINATED"
                )
                response = await direct_read(
                    client, apps, provider, switch_token
                )
                assert response.status_code == 404
                assert not response.content
                assert last_data_read(ndb)["detail"] == "transfer blocked"
            finally:
                transfer.STATE_TIMEOUT = original_timeout

            original_timeout = transfer.STATE_TIMEOUT
            transfer.STATE_TIMEOUT = 0.2
            try:
                provider, consumer = pid(), pid()
                ndb.create_transfer(
                    provider, consumer, "provider", "university", agreement_id,
                )
                udb.create_transfer(
                    provider, consumer, "consumer", "ngo", agreement_id,
                )
                assert await transfer.send_termination(
                    apps["ngo"], provider, role="provider"
                ) is True
                assert (
                    ndb.get_transfer(provider_pid=provider)["state"]
                    == "TERMINATED"
                )
                assert (
                    udb.get_transfer(provider_pid=provider)["state"]
                    == "TERMINATED"
                )
            finally:
                transfer.STATE_TIMEOUT = original_timeout

            transport.drop_reply_types = {"ContractNegotiationEventMessage"}
            lost_confirmation = await negotiate(
                apps["university"], request_offer("nest-totals"), http
            )
            assert lost_confirmation["state"] == "FINALIZED"
            assert lost_confirmation["blocked"] == 0
            lost_agreement = lost_confirmation["agreement"]["@id"]
            lost_provider_pid = lost_confirmation["provider_pid"]
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(
                    provider_pid=lost_provider_pid
                )["blocked"]
                == 1,
            )
            assert (
                ndb.get_negotiation(provider_pid=lost_provider_pid)["state"]
                == "VERIFIED"
            )
            before_count = ndb.transfer_count()
            refused = await transfer.transfer(
                apps["university"], lost_agreement, http
            )
            assert refused["blocked"] == 1
            assert refused["state"] == "REQUESTED"
            assert ndb.transfer_count() == before_count
            transport.drop_reply_types.clear()

            fresh_again = await transfer.transfer(
                apps["university"], agreement_id, http
            )
            assert fresh_again["state"] == "STARTED"
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(
                    provider_pid=fresh_again["provider_pid"]
                )["state"]
                == "STARTED",
            )
            before_c_reads = udb.audit_count("data_read")
            response = await transfer.read(
                apps["university"], fresh_again["provider_pid"], http
            )
            assert response.status_code == 200
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "allowed"

            original_get = http.get

            async def lost_confirm(url, **kwargs):
                if "/dsp/transfers/" in url:
                    raise httpx.ReadTimeout("confirm GET lost")
                return await original_get(url, **kwargs)

            http.get = lost_confirm
            try:
                unconfirmed = await transfer.transfer(
                    apps["university"], agreement_id, http
                )
            finally:
                http.get = original_get
            assert unconfirmed["state"] == "STARTED"
            assert unconfirmed["blocked"] == 0
            unconfirmed_pid = unconfirmed["provider_pid"]
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=unconfirmed_pid)["state"]
                == "STARTED",
            )
            before_c_reads = udb.audit_count("data_read")
            response = await transfer.read(
                apps["university"], unconfirmed_pid, http
            )
            assert response.status_code == 200
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "allowed"
            assert (
                await transfer.terminate(apps["university"], unconfirmed_pid)
                is True
            )

            before_p_reads = ndb.audit_count("data_read")
            before_c_reads = udb.audit_count("data_read")

            async def failing_get(url, **kwargs):
                if "/data/" in url:
                    raise httpx.ReadTimeout("no reply")
                return await original_get(url, **kwargs)

            http.get = failing_get
            try:
                assert await transfer.read(
                    apps["university"], fresh_again["provider_pid"], http
                ) is None
            finally:
                http.get = original_get
            assert ndb.audit_count("data_read") == before_p_reads
            assert udb.audit_count("data_read") == before_c_reads + 1
            assert last_data_read(udb)["detail"] == "no reply"

            late_provider, late_consumer = pid(), pid()
            udb.create_transfer(
                late_provider, late_consumer, "consumer", "ngo",
                agreement_id,
            )
            first_token = secrets.token_urlsafe(24)
            second_token = secrets.token_urlsafe(24)
            seen_token = {}
            original_transition = udb.transition

            def capture_transition(*args, **kwargs):
                result = original_transition(*args, **kwargs)
                seen_token["value"] = apps["university"].state.data_tokens.get(
                    late_provider
                )
                return result

            udb.transition = capture_transition
            try:
                response = await post_as(
                    client,
                    apps["ngo"],
                    "university",
                    f"{BASE_URLS['university']}/dsp/transfers/{late_consumer}/start",
                    message(
                        "TransferStartMessage",
                        late_consumer,
                        late_provider,
                        dataAddress=address_for(late_provider, first_token),
                    ),
                )
            finally:
                udb.transition = original_transition
            assert response.status_code == 200
            assert seen_token["value"] == first_token
            before_audit = udb.audit_count()
            response = await post_as(
                client,
                apps["ngo"],
                "university",
                f"{BASE_URLS['university']}/dsp/transfers/{late_consumer}/start",
                message(
                    "TransferStartMessage",
                    late_consumer,
                    late_provider,
                    dataAddress=address_for(late_provider, second_token),
                ),
            )
            assert response.status_code == 400
            assert udb.get_transfer(provider_pid=late_provider)["state"] == "STARTED"
            assert apps["university"].state.data_tokens[late_provider] == first_token
            assert udb.audit_count() == before_audit
            udb.transition(
                late_provider, "STARTED", "COMPLETED",
                now_text(apps["university"]), "test_setup", kind="transfer",
            )
            before_audit = udb.audit_count()
            response = await post_as(
                client,
                apps["ngo"],
                "university",
                f"{BASE_URLS['university']}/dsp/transfers/{late_consumer}/start",
                message(
                    "TransferStartMessage",
                    late_consumer,
                    late_provider,
                    dataAddress=address_for(late_provider, second_token),
                ),
            )
            assert response.status_code == 400
            assert (
                udb.get_transfer(provider_pid=late_provider)["state"] == "COMPLETED"
            )
            assert apps["university"].state.data_tokens[late_provider] == first_token
            assert udb.audit_count() == before_audit

            endpoint_provider, endpoint_consumer = pid(), pid()
            udb.create_transfer(
                endpoint_provider, endpoint_consumer, "consumer", "ngo",
                agreement_id,
            )
            before_audit = udb.audit_count()
            response = await post_as(
                client,
                apps["ngo"],
                "university",
                f"{BASE_URLS['university']}/dsp/transfers/{endpoint_consumer}/start",
                message(
                    "TransferStartMessage",
                    endpoint_consumer,
                    endpoint_provider,
                    dataAddress=address_for(pid(), secrets.token_urlsafe(24)),
                ),
            )
            assert response.status_code == 400
            assert (
                udb.get_transfer(provider_pid=endpoint_provider)["state"]
                == "REQUESTED"
            )
            assert endpoint_provider not in apps["university"].state.data_tokens
            assert udb.audit_count() == before_audit

            get_provider, get_consumer = pid(), pid()
            ndb.create_transfer(
                get_provider, get_consumer, "provider", "university", agreement_id,
            )
            udb.create_transfer(
                get_provider, get_consumer, "consumer", "ngo", agreement_id,
            )
            assert (
                await get_transfer_pair(
                    client, apps, ndb.get_transfer(provider_pid=get_provider)
                )
                == "REQUESTED"
            )

            before_count = ndb.transfer_count()
            before_audit = ndb.audit_count()
            fake = FakeClient(
                lambda _body: SimpleNamespace(
                    status_code=201, json=lambda: {"bad": True}
                )
            )
            bad_ack = await transfer.transfer(
                apps["university"], agreement_id, fake
            )
            assert bad_ack["blocked"] == 1
            assert bad_ack["state"] == "REQUESTED"
            assert ndb.transfer_count() == before_count
            assert ndb.audit_count() == before_audit
            lost = FakeClient(
                lambda _body: httpx.ReadTimeout("request ACK lost")
            )
            lost_ack = await transfer.transfer(
                apps["university"], agreement_id, lost
            )
            assert lost_ack["blocked"] == 1
            assert lost_ack["state"] == "REQUESTED"
            assert ndb.transfer_count() == before_count
            assert ndb.audit_count() == before_audit

            consumer_pid = pid()
            provider_pid = pid()
            pending_pid = f"urn:uuid:pending-{uuid.uuid4()}"
            udb.create_transfer(
                pending_pid,
                consumer_pid,
                "consumer",
                "ngo",
                agreement_id,
            )
            started = signal_when_waiting(udb, "wait_for_provider_pid")
            early_token = secrets.token_urlsafe(24)
            task = asyncio.create_task(
                post_as(
                    client,
                    apps["ngo"],
                    "university",
                    f"{BASE_URLS['university']}/dsp/transfers/{consumer_pid}/start",
                    message(
                        "TransferStartMessage",
                        consumer_pid,
                        provider_pid,
                        dataAddress=address_for(provider_pid, early_token),
                    ),
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            udb.bind_provider_pid(consumer_pid, provider_pid, kind="transfer")
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert (
                udb.get_transfer(provider_pid=provider_pid)["state"] == "STARTED"
            )
            assert (
                apps["university"].state.data_tokens[provider_pid] == early_token
            )

            early_provider, early_consumer = pid(), pid()
            ndb.create_transfer(
                early_provider,
                early_consumer,
                "provider",
                "university",
                agreement_id,
            )
            started = signal_when_waiting(ndb, "wait_for_state")
            task = asyncio.create_task(
                post_as(
                    client,
                    apps["university"],
                    "ngo",
                    f"{BASE_URLS['ngo']}/dsp/transfers/{early_provider}"
                    "/completion",
                    message(
                        "TransferCompletionMessage", early_consumer, early_provider
                    ),
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            ndb.transition(
                early_provider,
                "REQUESTED",
                "STARTED",
                now_text(apps["ngo"]),
                "test_setup",
                kind="transfer",
            )
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert (
                ndb.get_transfer(provider_pid=early_provider)["state"]
                == "COMPLETED"
            )

            read_provider, read_consumer = pid(), pid()
            ndb.create_transfer(
                read_provider,
                read_consumer,
                "provider",
                "university",
                agreement_id,
            )
            early_read_token = secrets.token_urlsafe(24)
            expires = apps["ngo"].state.token_clock().timestamp() + 300
            ndb.set_transfer_token(
                read_provider, transfer.token_digest(early_read_token), expires
            )
            started = signal_when_waiting(ndb, "wait_for_state")
            task = asyncio.create_task(
                client.get(
                    f"{BASE_URLS['ngo']}/data/{read_provider}",
                    headers={
                        "Authorization": (
                            f"Bearer {apps['university'].state.jwt.issue('ngo')}"
                        ),
                        "X-Data-Token": early_read_token,
                    },
                )
            )
            assert await asyncio.to_thread(started.wait, 1)
            ndb.transition(
                read_provider,
                "REQUESTED",
                "STARTED",
                now_text(apps["ngo"]),
                "test_setup",
                kind="transfer",
            )
            response = await asyncio.wait_for(task, timeout=3)
            assert response.status_code == 200
            assert response.json()["total"] == 21

            blocked_provider, blocked_consumer = pid(), pid()
            ndb.create_transfer(
                blocked_provider,
                blocked_consumer,
                "provider",
                "university",
                agreement_id,
            )
            blocked_token = secrets.token_urlsafe(24)
            ndb.set_transfer_token(
                blocked_provider,
                transfer.token_digest(blocked_token),
                apps["ngo"].state.token_clock().timestamp() + 300,
            )
            ndb.block_transfer(
                blocked_provider,
                now_text(apps["ngo"]),
                "test blocked",
                expected="REQUESTED",
            )
            response = await client.get(
                f"{BASE_URLS['ngo']}/data/{blocked_provider}",
                headers={
                    "Authorization": (
                        f"Bearer {apps['university'].state.jwt.issue('ngo')}"
                    ),
                    "X-Data-Token": blocked_token,
                },
            )
            assert response.status_code == 404
            assert not response.content
            assert last_data_read(ndb)["detail"] == "transfer blocked"

            started_provider, started_consumer = pid(), pid()
            ndb.create_transfer(
                started_provider, started_consumer, "provider", "university",
                agreement_id,
            )
            started_token = secrets.token_urlsafe(24)
            ndb.set_transfer_token(
                started_provider,
                transfer.token_digest(started_token),
                apps["ngo"].state.token_clock().timestamp() + 300,
            )
            ndb.transition(
                started_provider, "REQUESTED", "STARTED",
                now_text(apps["ngo"]), "test_setup", kind="transfer",
            )
            ndb.block_transfer(
                started_provider, now_text(apps["ngo"]), "test blocked",
                expected="STARTED",
            )
            before_audit = ndb.audit_count("data_read")
            response = await direct_read(
                client, apps, started_provider, started_token
            )
            assert response.status_code == 404
            assert not response.content
            assert ndb.audit_count("data_read") == before_audit + 1
            assert last_data_read(ndb)["detail"] == "transfer blocked"

            monkeypatch.setattr(transfer, "STATE_TIMEOUT", 0.2)
            transport.fail_types = {"TransferStartMessage"}
            before_failed = ndb.audit_count("callback_failed")
            undelivered = await transfer.transfer(
                apps["university"], agreement_id, http
            )
            assert undelivered["blocked"] == 1
            assert undelivered["state"] == "REQUESTED"
            undelivered_pid = undelivered["provider_pid"]
            assert (
                ndb.get_transfer(provider_pid=undelivered_pid)["blocked"] == 1
            )
            assert ndb.audit_count("callback_failed") == before_failed + 1
            assert undelivered_pid not in apps["university"].state.data_tokens
            transport.fail_types.clear()


def test_transfer_early_lost_and_timeouts(tmp_path, monkeypatch) -> None:
    asyncio.run(
        asyncio.wait_for(run_early_and_lost(tmp_path, monkeypatch), timeout=30)
    )


async def run_clocks_and_audit(database_dir) -> None:
    registry = load_registry()
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        ndb = apps["ngo"].state.database
        udb = apps["university"].state.database
        async with httpx.AsyncClient(
            verify=tls_context(), timeout=5, follow_redirects=False
        ) as client:
            http = ValidatingClient(client, registry)
            negotiation_process = await negotiate(
                apps["university"], request_offer("nest-locations"), http
            )
            assert negotiation_process["state"] == "FINALIZED"
            agreement_id = negotiation_process["agreement"]["@id"]
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(
                    provider_pid=negotiation_process["provider_pid"]
                )["state"]
                == "FINALIZED",
            )
            cutoff = datetime.fromisoformat(CUTOFF.replace("Z", "+00:00"))
            apps["ngo"].state.clock = lambda: cutoff
            process = await transfer.transfer(apps["university"], agreement_id, http)
            provider_pid = process["provider_pid"]
            assert process["state"] == "STARTED"
            await wait_for(
                ndb,
                lambda: ndb.get_transfer(provider_pid=provider_pid)["state"]
                == "STARTED",
            )
            token = apps["university"].state.data_tokens[provider_pid]

            before = ndb.audit_count("data_read")
            before_c = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], provider_pid, http)
            assert response.status_code == 200
            assert ndb.audit_count("data_read") == before + 1
            assert last_data_read(ndb)["detail"] == "allowed"
            assert udb.audit_count("data_read") == before_c + 1
            assert last_data_read(udb)["detail"] == "allowed"

            apps["ngo"].state.clock = lambda: cutoff + timedelta(seconds=1)
            before = ndb.audit_count("data_read")
            before_c = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], provider_pid, http)
            assert response.status_code == 404
            assert not response.content
            assert ndb.audit_count("data_read") == before + 1
            assert last_data_read(ndb)["detail"] == "policy expired"
            assert udb.audit_count("data_read") == before_c + 1
            assert last_data_read(udb)["detail"] == "refused"

            apps["ngo"].state.clock = lambda: cutoff
            real_now = datetime.now(UTC)
            apps["ngo"].state.token_clock = lambda: real_now + timedelta(
                seconds=transfer.TOKEN_LIFETIME_SECONDS + 1
            )
            before = ndb.audit_count("data_read")
            before_c = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], provider_pid, http)
            assert response.status_code == 404
            assert not response.content
            assert ndb.audit_count("data_read") == before + 1
            assert last_data_read(ndb)["detail"] == "token expired"
            assert udb.audit_count("data_read") == before_c + 1
            assert last_data_read(udb)["detail"] == "refused"

            apps["ngo"].state.token_clock = lambda: real_now
            before_c = udb.audit_count("data_read")
            response = await transfer.read(apps["university"], provider_pid, http)
            assert response.status_code == 200
            assert last_data_read(ndb)["detail"] == "allowed"
            assert udb.audit_count("data_read") == before_c + 1
            assert last_data_read(udb)["detail"] == "allowed"

            location_token = secrets.token_urlsafe(24)
            for changing in ("policy", "token"):
                waiting_pid = pid()
                ndb.create_transfer(
                    waiting_pid, pid(), "provider", "university", agreement_id,
                )
                scenario_now = datetime.now(UTC)
                apps["ngo"].state.clock = lambda: cutoff
                apps["ngo"].state.token_clock = lambda now=scenario_now: now
                ndb.set_transfer_token(
                    waiting_pid,
                    transfer.token_digest(location_token),
                    scenario_now.timestamp() + transfer.TOKEN_LIFETIME_SECONDS,
                )
                started = signal_when_waiting(ndb, "wait_for_state")
                task = asyncio.create_task(
                    direct_read(client, apps, waiting_pid, location_token)
                )
                assert await asyncio.to_thread(started.wait, 1)
                if changing == "policy":
                    apps["ngo"].state.clock = lambda: cutoff + timedelta(seconds=1)
                    reason = "policy expired"
                else:
                    apps["ngo"].state.token_clock = lambda now=scenario_now: (
                        now
                        + timedelta(seconds=transfer.TOKEN_LIFETIME_SECONDS + 1)
                    )
                    reason = "token expired"
                ndb.transition(
                    waiting_pid, "REQUESTED", "STARTED",
                    now_text(apps["ngo"]), "test_setup", kind="transfer",
                )
                response = await asyncio.wait_for(task, timeout=3)
                assert response.status_code == 404, changing
                assert not response.content
                assert last_data_read(ndb)["detail"] == reason

            apps["ngo"].state.clock = lambda: cutoff
            apps["ngo"].state.token_clock = lambda: real_now
            apps["ngo"].state.clock = lambda: cutoff + timedelta(seconds=1)
            before_count = ndb.transfer_count()
            refused = await transfer.transfer(
                apps["university"], agreement_id, http
            )
            assert refused["blocked"] == 1
            assert refused["state"] == "REQUESTED"
            assert ndb.transfer_count() == before_count
            assert all(token not in str(row) for row in audit_rows(ndb))


def test_transfer_policy_and_token_clocks(tmp_path) -> None:
    asyncio.run(asyncio.wait_for(run_clocks_and_audit(tmp_path), timeout=25))


async def run_before_start(database_dir, monkeypatch) -> None:
    registry = load_registry()
    with run_connectors(database_dir=database_dir) as apps:
        transport = ControlledTransport(registry)
        for app in apps.values():
            app.state.transport = transport
        ndb = apps["ngo"].state.database
        async with httpx.AsyncClient(
            verify=tls_context(), timeout=5, follow_redirects=False
        ) as client:
            http = ValidatingClient(client, registry)
            negotiation_process = await negotiate(
                apps["university"], request_offer("nest-totals"), http
            )
            agreement_id = negotiation_process["agreement"]["@id"]
            await wait_for(
                ndb,
                lambda: ndb.get_negotiation(
                    provider_pid=negotiation_process["provider_pid"]
                )["state"]
                == "FINALIZED",
            )
            monkeypatch.setattr(transfer, "STATE_TIMEOUT", 0.2)
            provider_pid = pid()
            token = secrets.token_urlsafe(24)
            ndb.create_transfer(
                provider_pid,
                pid(),
                "provider",
                "university",
                agreement_id,
            )
            ndb.set_transfer_token(
                provider_pid,
                transfer.token_digest(token),
                apps["ngo"].state.token_clock().timestamp() + 300,
            )
            response = await client.get(
                f"{BASE_URLS['ngo']}/data/{provider_pid}",
                headers={
                    "Authorization": (
                        f"Bearer {apps['university'].state.jwt.issue('ngo')}"
                    ),
                    "X-Data-Token": token,
                },
            )
            assert response.status_code == 404
            assert not response.content
            assert last_data_read(ndb)["detail"] == "not started"


def test_transfer_before_start_returns_404(tmp_path, monkeypatch) -> None:
    asyncio.run(
        asyncio.wait_for(run_before_start(tmp_path, monkeypatch), timeout=15)
    )


async def run_state_matrix(database_dir, monkeypatch) -> None:
    registry = load_registry()
    error_schema = validator("transfer-error-schema.json", registry)
    monkeypatch.setattr(transfer, "STATE_TIMEOUT", 0.2)
    states = ("REQUESTED", "STARTED", "COMPLETED", "TERMINATED")
    def create_row(state, database, receiver_role, sender, app):
        provider_pid, consumer_pid = pid(), pid()
        database.create_transfer(
            provider_pid,
            consumer_pid,
            receiver_role,
            sender,
            pid(),
        )
        if state in {"STARTED", "COMPLETED"}:
            database.transition(
                provider_pid,
                "REQUESTED",
                "STARTED",
                now_text(app),
                "test_setup",
                kind="transfer",
            )
        if state == "COMPLETED":
            database.transition(
                provider_pid,
                "STARTED",
                "COMPLETED",
                now_text(app),
                "test_setup",
                kind="transfer",
            )
        if state == "TERMINATED":
            database.transition(
                provider_pid,
                "REQUESTED",
                "TERMINATED",
                now_text(app),
                "test_setup",
                kind="transfer",
            )
        path_pid = provider_pid if receiver_role == "provider" else consumer_pid
        return provider_pid, consumer_pid, path_pid

    with run_connectors(database_dir=database_dir) as apps:
        async with httpx.AsyncClient(
            verify=tls_context(), timeout=5, follow_redirects=False
        ) as client:
            for sender_role in ("consumer", "provider"):
                if sender_role == "consumer":
                    receiver, receiver_role, sender = "ngo", "provider", "university"
                else:
                    receiver, receiver_role, sender = "university", "consumer", "ngo"
                app = apps[receiver]
                database = app.state.database

                for state in states:
                    provider_pid, consumer_pid, path_pid = create_row(
                        state, database, receiver_role, sender, app
                    )
                    audit_before = database.audit_count()
                    response = await post_as(
                        client,
                        apps[sender],
                        receiver,
                        f"{BASE_URLS[receiver]}/dsp/transfers/{path_pid}"
                        "/completion",
                        message(
                            "TransferCompletionMessage", consumer_pid, provider_pid
                        ),
                    )
                    row = database.get_transfer(provider_pid=provider_pid)
                    if state == "STARTED" and sender_role:
                        assert response.status_code == 200
                        assert row["state"] == "COMPLETED"
                        assert database.audit_count() == audit_before + 1
                    else:
                        assert response.status_code == 400, (sender_role, state)
                        assert row["state"] == state
                        assert database.audit_count() == audit_before
                        error_schema.validate(response.json())

                    provider_pid, consumer_pid, path_pid = create_row(
                        state, database, receiver_role, sender, app
                    )
                    audit_before = database.audit_count()
                    response = await post_as(
                        client,
                        apps[sender],
                        receiver,
                        f"{BASE_URLS[receiver]}/dsp/transfers/{path_pid}"
                        "/termination",
                        message(
                            "TransferTerminationMessage",
                            consumer_pid,
                            provider_pid,
                            reason=["Done"],
                        ),
                    )
                    row = database.get_transfer(provider_pid=provider_pid)
                    if state in {"REQUESTED", "STARTED"}:
                        assert response.status_code == 200
                        assert row["state"] == "TERMINATED"
                        assert database.audit_count() == audit_before + 1
                    else:
                        assert response.status_code == 400, (sender_role, state)
                        assert row["state"] == state
                        assert database.audit_count() == audit_before
                        error_schema.validate(response.json())

                provider_pid, consumer_pid, path_pid = create_row(
                    "STARTED", database, receiver_role, sender, app
                )
                database.block_transfer(
                    provider_pid, now_text(app), "test blocked", expected="STARTED"
                )
                for suffix, kind in (
                    ("completion", "TransferCompletionMessage"),
                    ("termination", "TransferTerminationMessage"),
                ):
                    body = message(kind, consumer_pid, provider_pid)
                    if suffix == "termination":
                        body["reason"] = ["Done"]
                    audit_before = database.audit_count()
                    response = await post_as(
                        client,
                        apps[sender],
                        receiver,
                        f"{BASE_URLS[receiver]}/dsp/transfers/{path_pid}/{suffix}",
                        body,
                    )
                    assert response.status_code == 400
                    error_schema.validate(response.json())
                    row = database.get_transfer(provider_pid=provider_pid)
                    assert row["state"] == "STARTED"
                    assert row["blocked"] == 1
                    assert database.audit_count() == audit_before

                malformed = await client.post(
                    f"{BASE_URLS[receiver]}/dsp/transfers/{path_pid}/completion",
                    content=b"{broken",
                    headers={
                        "Authorization": (
                            f"Bearer {apps[sender].state.jwt.issue(receiver)}"
                        ),
                        "Content-Type": "application/json",
                    },
                )
                assert malformed.status_code == 400
                assert not malformed.content
                for change in ("empty-reason", "reason-not-list", "code-not-string"):
                    provider_pid, consumer_pid, path_pid = create_row(
                        "STARTED", database, receiver_role, sender, app
                    )
                    audit_before = database.audit_count()
                    body = message(
                        "TransferTerminationMessage", consumer_pid, provider_pid
                    )
                    if change == "empty-reason":
                        body["reason"] = []
                    elif change == "reason-not-list":
                        body["reason"] = "no"
                    else:
                        body["code"] = 1
                    response = await post_as(
                        client,
                        apps[sender],
                        receiver,
                        f"{BASE_URLS[receiver]}/dsp/transfers/{path_pid}"
                        "/termination",
                        body,
                    )
                    assert response.status_code == 400
                    error_schema.validate(response.json())
                    assert (
                        database.get_transfer(provider_pid=provider_pid)["state"]
                        == "STARTED"
                    )
                    assert database.audit_count() == audit_before


def test_transfer_completion_and_termination_states(
    tmp_path, monkeypatch
) -> None:
    asyncio.run(
        asyncio.wait_for(run_state_matrix(tmp_path, monkeypatch), timeout=30)
    )

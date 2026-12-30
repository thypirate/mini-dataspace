import asyncio
from datetime import UTC, datetime, timedelta

import httpx
import jsonschema
import pytest
from schema_support import load_registry, validator

from demo import run_connectors
from mini_dataspace.config import BASE_URLS, ROOT

VERSION_SCHEMA = "protocol-version-schema.json"
CATALOG_SCHEMA = "catalog-schema.json"
DATASET_SCHEMA = "dataset-schema.json"
ERROR_SCHEMA = "catalog-error-schema.json"
REQUEST_SCHEMA = "catalog-request-message-schema.json"


def test_catalog_offers_and_errors_validate_offline(make_token) -> None:
    registry = load_registry()
    with run_connectors():
        with httpx.Client(verify=str(ROOT / "certs" / "ca.pem"), timeout=5) as client:
            for consumer in ("university", "tours"):
                token = make_token(issuer=consumer)
                headers = {"Authorization": f"Bearer {token}"}
                version = client.get(f"{BASE_URLS['ngo']}/.well-known/dspace-version")
                assert version.status_code == 200
                validator(VERSION_SCHEMA, registry).validate(version.json())
                assert version.json()["protocolVersions"] == [
                    {"version": "2025-1", "path": "/dsp", "binding": "HTTPS"}
                ]

                request = {
                    "@context": ["https://w3id.org/dspace/2025/1/context.jsonld"],
                    "@type": "CatalogRequestMessage",
                }
                validator(REQUEST_SCHEMA, registry).validate(request)
                response = client.post(
                    f"{BASE_URLS['ngo']}/dsp/catalog/request", headers=headers, json=request
                )
                assert response.status_code == 200
                validator(CATALOG_SCHEMA, registry).validate(response.json())
                offers = response.json()["dataset"]
                assert {item["@id"] for item in offers} == {"nest-totals", "nest-locations"}
                assert all("target" not in item["hasPolicy"][0] for item in offers)
                assert all(
                    "target" not in permission
                    for item in offers
                    for permission in item["hasPolicy"][0]["permission"]
                )

                for dataset_id in ("nest-totals", "nest-locations"):
                    dataset = client.get(
                        f"{BASE_URLS['ngo']}/dsp/catalog/datasets/{dataset_id}",
                        headers={"Authorization": f"Bearer {make_token(issuer=consumer)}"},
                    )
                    assert dataset.status_code == 200
                    validator(DATASET_SCHEMA, registry).validate(dataset.json())
                    assert "target" not in dataset.json()["hasPolicy"][0]

                malformed = [
                    b'{"a":' * 2000 + b"1" + b"}" * 2000,
                    b'{"n":' + b"9" * 5000 + b"}",
                ]
                errors = [
                    client.post(
                        f"{BASE_URLS['ngo']}/dsp/catalog/request",
                        headers={"Authorization": f"Bearer {make_token(issuer=consumer)}"},
                        json={**request, "filter": []},
                    ),
                    client.get(
                        f"{BASE_URLS['ngo']}/dsp/catalog/datasets/missing",
                        headers={"Authorization": f"Bearer {make_token(issuer=consumer)}"},
                    ),
                    client.post(f"{BASE_URLS['ngo']}/dsp/catalog/request", json=request),
                    *[
                        client.post(
                            f"{BASE_URLS['ngo']}/dsp/catalog/request",
                            headers={
                                "Authorization": f"Bearer {make_token(issuer=consumer)}"
                            },
                            content=body,
                        )
                        for body in malformed
                    ],
                ]
                assert [item.status_code for item in errors] == [400, 404, 401, 400, 400]
                for error in errors:
                    validator(ERROR_SCHEMA, registry).validate(error.json())
                    assert error.json()["@type"] == "CatalogError"


def test_jwt_rejections_and_atomic_replay(make_token) -> None:
    now = datetime.now(UTC)
    cases = [
        make_token(issued_at=now - timedelta(minutes=2), expires_at=now - timedelta(minutes=1)),
        make_token(issued_at=now + timedelta(seconds=5)),
        make_token(expires_at=now + timedelta(seconds=61)),
        make_token(audience="university"),
        make_token(key_issuer="tours"),
        make_token(issuer="unknown", key_issuer="tours"),
    ]
    with run_connectors():
        with httpx.Client(verify=str(ROOT / "certs" / "ca.pem"), timeout=5) as client:
            url = f"{BASE_URLS['ngo']}/dsp/catalog/datasets/nest-totals"
            for token in cases:
                response = client.get(url, headers={"Authorization": f"Bearer {token}"})
                assert response.status_code == 401
                assert response.json()["@type"] == "CatalogError"

            token = make_token()
            headers = {"Authorization": f"Bearer {token}"}
            assert client.get(url, headers=headers).status_code == 200
            replay = client.get(url, headers=headers)
            assert replay.status_code == 401
            assert replay.json()["@type"] == "CatalogError"

            async def race():
                racing_token = make_token()
                async with httpx.AsyncClient(
                    verify=str(ROOT / "certs" / "ca.pem"), timeout=5
                ) as async_client:
                    responses = await asyncio.gather(
                        *[
                            async_client.get(
                                url, headers={"Authorization": f"Bearer {racing_token}"}
                            )
                            for _ in range(2)
                        ]
                    )
                    return [response.status_code for response in responses]

            assert sorted(asyncio.run(race())) == [200, 401]


def test_missing_pid_is_rejected_by_official_negotiation_schema() -> None:
    registry = load_registry()
    process = {
        "@context": ["https://w3id.org/dspace/2025/1/context.jsonld"],
        "@type": "ContractNegotiation",
        "consumerPid": "urn:uuid:consumer",
        "state": "REQUESTED",
    }
    with pytest.raises(jsonschema.ValidationError):
        validator("contract-negotiation-schema.json", registry).validate(process)

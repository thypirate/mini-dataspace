from copy import deepcopy
from typing import Any

CONTEXT = ["https://w3id.org/dspace/2025/1/context.jsonld"]
CUTOFF = "2030-01-01T00:00:00Z"


def offer(offer_id: str, restricted: bool) -> dict[str, Any]:
    permission: dict[str, Any] = {"action": "use"}
    if restricted:
        permission["constraint"] = [
            {"leftOperand": "purpose", "operator": "eq", "rightOperand": "research"},
            {"leftOperand": "dateTime", "operator": "lteq", "rightOperand": CUTOFF},
        ]
    return {
        "@id": offer_id,
        "@type": "Offer",
        "permission": [permission],
    }


def datasets(base_url: str) -> dict[str, dict[str, Any]]:
    result = {}
    for dataset_id, restricted in (("nest-totals", False), ("nest-locations", True)):
        policy_id = f"urn:uuid:mini-dataspace-offer-{dataset_id}"
        result[dataset_id] = {
            "@id": dataset_id,
            "@type": "Dataset",
            "hasPolicy": [offer(policy_id, restricted)],
            "distribution": [
                {
                    "@type": "Distribution",
                    "format": "application/json",
                    "accessService": {
                        "@id": f"{base_url}/dsp#data-service",
                        "@type": "DataService",
                        "endpointURL": f"{base_url}/dsp",
                    },
                }
            ],
        }
    return result


def catalog(participant_id: str, base_url: str) -> dict[str, Any]:
    all_datasets = datasets(base_url)
    return {
        "@context": CONTEXT,
        "@id": f"{base_url}/dsp/catalog",
        "@type": "Catalog",
        "participantId": participant_id,
        "service": [
            {
                "@id": f"{base_url}/dsp#data-service",
                "@type": "DataService",
                "endpointURL": f"{base_url}/dsp",
            }
        ],
        "dataset": deepcopy(list(all_datasets.values())),
    }


def standalone_dataset(dataset_id: str, base_url: str) -> dict[str, Any] | None:
    dataset = datasets(base_url).get(dataset_id)
    if dataset is None:
        return None
    return {"@context": CONTEXT, **deepcopy(dataset)}


def catalog_error(status: int, reason: str) -> tuple[int, dict[str, Any]]:
    return status, {
        "@context": CONTEXT,
        "@type": "CatalogError",
        "code": str(status),
        "reason": [reason],
    }

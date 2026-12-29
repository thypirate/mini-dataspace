import json
from pathlib import Path

from jsonschema import Draft201909Validator
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT201909

ROOT = Path(__file__).resolve().parents[1]


def fail_network(uri: str):
    raise AssertionError(f"Unexpected schema retrieval: {uri}")


def load_registry() -> Registry:
    resources = []
    repairs = 0
    for path in (ROOT / "schemas").glob("*schema.json"):
        document = json.loads(path.read_text())
        if path.name in {"transfer-termination-message-schema.json", "transfer-error-schema.json"}:
            definition = json.dumps(document)
            old = '#definitions/AbstractTransferCodeMessage'
            assert definition.count(old) == 1
            repaired = definition.replace(old, '#/definitions/AbstractTransferCodeMessage')
            document = json.loads(repaired)
            repairs += 1
        resource = Resource.from_contents(document, default_specification=DRAFT201909)
        resources.append((document["$id"], resource))
    assert repairs == 2
    return Registry(retrieve=fail_network).with_resources(resources)


def validator(name: str, registry: Registry) -> Draft201909Validator:
    schema = json.loads((ROOT / "schemas" / name).read_text())
    return Draft201909Validator(schema, registry=registry)

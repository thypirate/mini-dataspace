import base64
import json
from dataclasses import dataclass
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey


class TrustError(RuntimeError):
    pass


@dataclass(frozen=True)
class Participant:
    id: str
    base_url: str
    callback_address: str
    public_key: bytes
    approved_purposes: tuple[str, ...]


class TrustStore:
    def __init__(self, path: Path, authority_key_path: Path):
        document = json.loads(path.read_text())
        if document.get("signatureAlgorithm") != "Ed25519":
            raise TrustError("Unsupported trust-list signature algorithm")
        participants = document.get("participants")
        if not isinstance(participants, list):
            raise TrustError("Trust list has no participants")
        payload = json.dumps(participants, separators=(",", ":"), sort_keys=True).encode()
        authority = serialization.load_pem_public_key(authority_key_path.read_bytes())
        if not isinstance(authority, Ed25519PublicKey):
            raise TrustError("Authority key must be Ed25519")
        try:
            authority.verify(_decode(document["signature"]), payload)
        except Exception as error:
            raise TrustError("Trust-list signature is invalid") from error

        self.participants: dict[str, Participant] = {}
        for item in participants:
            participant = Participant(
                id=item["id"],
                base_url=item["baseUrl"].rstrip("/"),
                callback_address=item["callbackAddress"].rstrip("/"),
                public_key=_decode(item["publicKey"]),
                approved_purposes=tuple(item["approvedPurposes"]),
            )
            if participant.id in self.participants:
                raise TrustError("Duplicate participant")
            self.participants[participant.id] = participant

    def __getitem__(self, participant_id: str) -> Participant:
        return self.participants[participant_id]


def _decode(value: str) -> bytes:
    try:
        return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    except Exception as error:
        raise TrustError("Invalid base64url value") from error

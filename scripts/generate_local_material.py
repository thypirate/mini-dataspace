"""Generate ignored local demo keys, TLS certificates, and a signed trust list."""

import base64
import json
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.x509.oid import NameOID

ROOT = Path(__file__).resolve().parents[1]
MEMBERS = {
    "ngo": ("https://localhost:8001", []),
    "university": ("https://localhost:8002", ["research"]),
    "tours": ("https://localhost:8003", []),
}


def b64url(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode()


def write_private_key(path: Path, key: Ed25519PrivateKey) -> None:
    path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    path.chmod(0o600)


def main() -> None:
    keys = ROOT / "keys"
    certs = ROOT / "certs"
    trust = ROOT / "trust"
    keys.mkdir(exist_ok=True)
    certs.mkdir(exist_ok=True)
    trust.mkdir(exist_ok=True)

    authority = Ed25519PrivateKey.generate()
    write_private_key(keys / "authority.pem", authority)
    (keys / "authority-public.pem").write_bytes(
        authority.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )

    participants = []
    for member, (base_url, purposes) in MEMBERS.items():
        private = Ed25519PrivateKey.generate()
        write_private_key(keys / f"{member}.pem", private)
        public = private.public_key().public_bytes(
            serialization.Encoding.Raw, serialization.PublicFormat.Raw
        )
        participants.append(
            {
                "id": member,
                "baseUrl": base_url,
                "callbackAddress": base_url,
                "publicKey": b64url(public),
                "approvedPurposes": purposes,
            }
        )

    payload = json.dumps(participants, separators=(",", ":"), sort_keys=True).encode()
    signed = {
        "participants": participants,
        "signature": b64url(authority.sign(payload)),
        "signatureAlgorithm": "Ed25519",
    }
    (trust / "participants.signed.json").write_text(json.dumps(signed, indent=2) + "\n")

    ca_key = Ed25519PrivateKey.generate()
    write_private_key(keys / "tls-ca.pem", ca_key)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Mini Dataspace Local CA")])
    now = datetime.now(UTC)
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()), critical=False
        )
        .sign(ca_key, algorithm=None)
    )
    (certs / "ca.pem").write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))

    server_key = Ed25519PrivateKey.generate()
    write_private_key(keys / "tls-server.pem", server_key)
    server_cert = (
        x509.CertificateBuilder()
        .subject_name(
            x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
        )
        .issuer_name(ca_cert.subject)
        .public_key(server_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=False)
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(server_key.public_key()), critical=False
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
            critical=False,
        )
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.DNSName("localhost"), x509.IPAddress(ip_address("127.0.0.1"))]
            ),
            critical=False,
        )
        .sign(ca_key, algorithm=None)
    )
    (certs / "server.pem").write_bytes(server_cert.public_bytes(serialization.Encoding.PEM))


if __name__ == "__main__":
    main()

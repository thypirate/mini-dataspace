import uuid
from datetime import UTC, datetime, timedelta

import jwt
import pytest

from mini_dataspace.config import ROOT


@pytest.fixture
def make_token():
    def make(
        issuer: str = "university",
        audience: str = "ngo",
        issued_at: datetime | None = None,
        expires_at: datetime | None = None,
        jti: str | None = None,
        key_issuer: str | None = None,
    ) -> str:
        issued_at = issued_at or datetime.now(UTC)
        expires_at = expires_at or issued_at + timedelta(seconds=30)
        claims = {
            "iss": issuer,
            "aud": audience,
            "iat": int(issued_at.timestamp()),
            "exp": int(expires_at.timestamp()),
            "jti": jti or uuid.uuid4().hex,
        }
        key = (ROOT / "keys" / f"{key_issuer or issuer}.pem").read_text()
        return jwt.encode(claims, key, algorithm="EdDSA")

    return make

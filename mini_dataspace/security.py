import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

import jwt
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from fastapi import Request

from .db import Database, ReplayError
from .trust import TrustStore

MAX_LIFETIME = 60


class AuthenticationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Identity:
    id: str


class JWTService:
    def __init__(
        self, participant_id: str, private_key_path, trust: TrustStore, database: Database
    ):
        self.participant_id = participant_id
        self.private_key = private_key_path.read_text()
        self.trust = trust
        self.database = database

    def issue(self, audience: str, now: datetime | None = None) -> str:
        now = now or datetime.now(UTC)
        issued_at = int(now.timestamp())
        return jwt.encode(
            {
                "iss": self.participant_id,
                "aud": audience,
                "iat": issued_at,
                "exp": issued_at + 30,
                "jti": uuid.uuid4().hex,
            },
            self.private_key,
            algorithm="EdDSA",
        )

    def verify(self, token: str, now: datetime | None = None) -> Identity:
        now = now or datetime.now(UTC)
        try:
            claims = jwt.decode(token, options={"verify_signature": False})
            issuer = claims["iss"]
            if not isinstance(issuer, str):
                raise AuthenticationError("Invalid issuer")
            participant = self.trust[issuer]
            public_key = Ed25519PublicKey.from_public_bytes(participant.public_key)
            claims = jwt.decode(
                token,
                key=public_key,
                algorithms=["EdDSA"],
                audience=self.participant_id,
                options={"require": ["iss", "aud", "iat", "exp", "jti"]},
            )
            issued_at = claims["iat"]
            expires_at = claims["exp"]
            jti = claims["jti"]
            if (
                type(issued_at) is not int
                or type(expires_at) is not int
                or not isinstance(jti, str)
                or not jti
            ):
                raise AuthenticationError("Invalid JWT claims")
            current = int(now.timestamp())
            if issued_at > current or not issued_at <= current < expires_at:
                raise AuthenticationError("JWT is not current")
            if expires_at - issued_at > MAX_LIFETIME or expires_at <= issued_at:
                raise AuthenticationError("JWT lifetime is invalid")
            self.database.insert_jti(issuer, jti, expires_at)
            return Identity(issuer)
        except ReplayError as error:
            raise AuthenticationError("JWT replay rejected") from error
        except (KeyError, jwt.PyJWTError, ValueError, TypeError) as error:
            raise AuthenticationError("JWT rejected") from error


async def authenticate(request: Request) -> Identity:
    authorization = request.headers.get("authorization", "")
    scheme, separator, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not separator or not token:
        raise AuthenticationError("Bearer token required")
    return request.app.state.jwt.verify(token)

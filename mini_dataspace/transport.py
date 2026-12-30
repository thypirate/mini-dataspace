import ssl

import httpx

from .config import ROOT


def tls_context() -> ssl.SSLContext:
    """Trust only the local demo certificate authority."""
    return ssl.create_default_context(cafile=str(ROOT / "certs" / "ca.pem"))


class HTTPTransport:
    async def post(self, url: str, body: dict, token: str) -> int:
        async with httpx.AsyncClient(
            verify=tls_context(), timeout=2, follow_redirects=False
        ) as client:
            response = await client.post(
                url, json=body, headers={"Authorization": f"Bearer {token}"}
            )
            return response.status_code


async def post_callback(app, peer: str, path: str, body: dict) -> bool:
    participant = app.state.trust[peer]
    token = app.state.jwt.issue(peer)
    try:
        status = await app.state.transport.post(
            participant.callback_address + path, body, token
        )
    except (httpx.HTTPError, OSError):
        return False
    return status == 200

import httpx

from .config import ROOT


class HTTPTransport:
    def __init__(self):
        self.ca_path = str(ROOT / "certs" / "ca.pem")

    async def post(self, url: str, body: dict, token: str) -> int:
        async with httpx.AsyncClient(
            verify=self.ca_path, timeout=2, follow_redirects=False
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

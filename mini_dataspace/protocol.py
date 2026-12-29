import httpx

from .catalog import CONTEXT


class ProtocolError(RuntimeError):
    pass


class ConnectorClient:
    def __init__(self, local_id: str, jwt_service, http: httpx.AsyncClient):
        self.local_id = local_id
        self.jwt = jwt_service
        self.http = http

    async def discover(self, base_url: str) -> str:
        response = await self.http.get(f"{base_url}/.well-known/dspace-version")
        response.raise_for_status()
        versions = response.json().get("protocolVersions", [])
        for item in versions:
            if item.get("version") == "2025-1" and item.get("binding") == "HTTPS":
                return base_url.rstrip("/") + item["path"]
        raise ProtocolError("No matching Dataspace Protocol version")

    async def catalog(self, base_url: str) -> dict:
        endpoint = await self.discover(base_url)
        response = await self.http.post(
            f"{endpoint}/catalog/request",
            headers={"Authorization": f"Bearer {self.jwt.issue(self._peer(endpoint, base_url))}"},
            json={"@context": CONTEXT, "@type": "CatalogRequestMessage"},
        )
        if response.status_code != 200:
            raise ProtocolError(f"Catalog request failed: {response.status_code}")
        return response.json()

    def _peer(self, endpoint: str, base_url: str) -> str:
        del endpoint
        normalized = base_url.rstrip("/")
        return next(
            participant.id
            for participant in self.jwt.trust.participants.values()
            if participant.base_url == normalized
        )

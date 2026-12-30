from datetime import UTC, datetime

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .catalog import CONTEXT, catalog, catalog_error, standalone_dataset
from .config import Config
from .db import Database
from .negotiation import parse, register_negotiation_routes
from .security import AuthenticationError, JWTService, authenticate
from .transfer import load_datasets, register_transfer_routes
from .transport import HTTPTransport
from .trust import TrustStore


def create_app(config: Config) -> FastAPI:
    # Startup fails closed if the signed membership list has been altered.
    trust = TrustStore(config.trust_path, config.authority_key_path)
    app = FastAPI(title=f"Mini Dataspace: {config.participant_id}")
    database = Database(config.database_path)
    app.state.config = config
    app.state.trust = trust
    app.state.database = database
    app.state.jwt = JWTService(config.participant_id, config.private_key_path, trust, database)
    app.state.clock = lambda: datetime.now(UTC)
    app.state.token_clock = lambda: datetime.now(UTC)
    app.state.data_tokens = {}
    app.state.datasets = (
        load_datasets(config.root) if config.participant_id == "ngo" else {}
    )
    app.state.transport = HTTPTransport()

    def error(status: int, reason: str) -> JSONResponse:
        status, body = catalog_error(status, reason)
        return JSONResponse(body, status_code=status)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"participant": config.participant_id, "status": "ok"}

    @app.get("/.well-known/dspace-version")
    async def version() -> dict:
        return {
            "protocolVersions": [{"version": "2025-1", "path": "/dsp", "binding": "HTTPS"}]
        }

    @app.post("/dsp/catalog/request")
    async def request_catalog(request: Request) -> JSONResponse:
        try:
            identity = await authenticate(request)
        except AuthenticationError:
            return error(401, "Authentication failed")
        body = await parse(request)
        if body is None:
            return error(400, "Malformed JSON")
        if body.get("@context") != CONTEXT or body.get("@type") != "CatalogRequestMessage":
            return error(400, "Invalid CatalogRequestMessage")
        if "filter" in body:
            return error(400, "Catalog filters are not supported")
        if config.participant_id != "ngo":
            return error(404, "This connector has no catalog")
        database.audit("catalog_read", _now(), peer=identity.id)
        return JSONResponse(catalog(config.participant_id, config.base_url))

    @app.get("/dsp/catalog/datasets/{dataset_id}")
    async def get_dataset(dataset_id: str, request: Request) -> JSONResponse:
        try:
            identity = await authenticate(request)
        except AuthenticationError:
            return error(401, "Authentication failed")
        dataset = standalone_dataset(dataset_id, config.base_url)
        if config.participant_id != "ngo" or dataset is None:
            return error(404, "Unknown dataset")
        database.audit("dataset_read", _now(), peer=identity.id, process_id=dataset_id)
        return JSONResponse(dataset)

    register_negotiation_routes(app)
    register_transfer_routes(app)
    return app


def _now() -> str:
    from datetime import UTC, datetime

    return datetime.now(UTC).isoformat().replace("+00:00", "Z")

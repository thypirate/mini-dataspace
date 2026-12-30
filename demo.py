"""Run the three local connectors and show the full dataspace story."""

import asyncio
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from copy import deepcopy
from datetime import timedelta
from pathlib import Path

import httpx
import uvicorn

from mini_dataspace.app import create_app
from mini_dataspace.catalog import CUTOFF
from mini_dataspace.config import BASE_URLS, ROOT, Config
from mini_dataspace.negotiation import negotiate
from mini_dataspace.policy import valid_utc
from mini_dataspace.protocol import ConnectorClient
from mini_dataspace.transfer import complete, read, transfer
from mini_dataspace.transport import tls_context


class ConnectorServer:
    def __init__(self, participant_id: str, database_path: Path):
        self.app = create_app(Config(participant_id, database_path))
        config = uvicorn.Config(
            self.app,
            host="127.0.0.1",
            port=int(BASE_URLS[participant_id].rsplit(":", 1)[1]),
            ssl_keyfile=str(ROOT / "keys" / "tls-server.pem"),
            ssl_certfile=str(ROOT / "certs" / "server.pem"),
            ssl_ca_certs=str(ROOT / "certs" / "ca.pem"),
            log_level="warning",
        )
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def start(self) -> None:
        self.thread.start()
        deadline = time.monotonic() + 10
        while not self.server.started:
            if time.monotonic() > deadline or not self.thread.is_alive():
                raise RuntimeError("Connector did not start")
            time.sleep(0.01)

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=10)
        if self.thread.is_alive():
            raise RuntimeError("Connector did not stop")


@contextmanager
def run_connectors(root: Path = ROOT, database_dir: Path | None = None) -> Iterator[None]:
    database_dir = database_dir or root
    servers = [
        ConnectorServer(member, database_dir / f"{member}.sqlite3")
        for member in ("ngo", "university", "tours")
    ]
    try:
        for server in servers:
            server.start()
        yield {server.app.state.config.participant_id: server.app for server in servers}
    finally:
        for server in reversed(servers):
            server.stop()


def check(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(f"Demo check failed: {message}")


class Trace:
    def __init__(self) -> None:
        self.lock = threading.Lock()

    def note(self, text: str = "") -> None:
        with self.lock:
            print(text, flush=True)

    def message(self, sender: str, receiver: str, label: str, outcome: object) -> None:
        self.note(f"{sender} -> {receiver}  {label}  {outcome}")


def receiver_for(url: str) -> str:
    for member, base_url in BASE_URLS.items():
        if url.startswith(base_url):
            return member
    raise RuntimeError(f"Unknown connector URL: {url}")


class TracedTransport:
    def __init__(self, sender: str, transport, trace: Trace):
        self.sender = sender
        self.transport = transport
        self.trace = trace

    async def post(self, url: str, body: dict, token: str) -> int:
        status = await self.transport.post(url, body, token)
        self.trace.message(self.sender, receiver_for(url), body["@type"], status)
        return status


class TracedClient:
    def __init__(self, sender: str, client: httpx.AsyncClient, trace: Trace):
        self.sender = sender
        self.client = client
        self.trace = trace

    async def post(self, url: str, *, json: dict, **kwargs):
        response = await self.client.post(url, json=json, **kwargs)
        self.trace.message(self.sender, receiver_for(url), json["@type"], response.status_code)
        return response

    async def get(self, url: str, **kwargs):
        response = await self.client.get(url, **kwargs)
        if "/.well-known/dspace-version" in url:
            label = "Version document"
        elif "/data/" in url:
            label = "Data read"
        else:
            label = "GET"
        self.trace.message(self.sender, receiver_for(url), label, response.status_code)
        return response


def offered_offer(catalog: dict, dataset_id: str) -> dict:
    for dataset in catalog["dataset"]:
        if dataset["@id"] == dataset_id:
            offer = deepcopy(dataset["hasPolicy"][0])
            offer["target"] = dataset_id
            return offer
    raise RuntimeError(f"Offer not found in catalog: {dataset_id}")


def last_data_read(database) -> dict:
    with database.connect() as connection:
        row = connection.execute(
            "SELECT event, peer, detail FROM audit WHERE event = 'data_read' "
            "ORDER BY id DESC LIMIT 1"
        ).fetchone()
    check(row is not None, "a data_read audit row exists")
    return dict(row)


def result_line(result: dict) -> str:
    head = (
        f"{result['consumer']} {result['dataset']}: "
        f"negotiation {result['negotiation']}"
    )
    if result["transfer"] is None:
        return f"{head}, no transfer"
    line = f"{head}, transfer {result['transfer']}, read {result['reads'][0]}"
    for status in result["reads"][1:]:
        line += f", then read {status} after the end date"
    return line


async def finish_negotiation(apps, http, member, offer, state, message):
    negotiation = await negotiate(apps[member], offer, http[member])
    check(negotiation["state"] == state, message)
    provider = await asyncio.to_thread(
        apps["ngo"].state.database.wait_for_terminal, negotiation["provider_pid"]
    )
    check(provider is not None and not provider["blocked"] and provider["state"] == state, message)
    return negotiation


async def successful_pull(apps, http, member, catalog, dataset, topic):
    negotiation = await finish_negotiation(
        apps, http, member, offered_offer(catalog, dataset), "FINALIZED",
        f"{member} {topic} negotiation finalized",
    )
    started = await transfer(apps[member], negotiation["agreement"]["@id"], http[member])
    check(started["state"] == "STARTED", f"{member} {topic} transfer started")
    provider_pid = started["provider_pid"]
    response = await read(apps[member], provider_pid, http[member])
    check(
        response is not None and response.status_code == 200,
        f"{member} {topic} read 200",
    )
    result = {
        "consumer": member,
        "dataset": dataset,
        "negotiation": negotiation["state"],
        "transfer": "STARTED",
        "reads": [response.status_code],
    }
    return result, provider_pid, response.json()


async def run_story(apps) -> None:
    trace = Trace()
    for app in apps.values():
        app.state.transport = TracedTransport(
            app.state.config.participant_id, app.state.transport, trace
        )
    ngo = apps["ngo"]
    cutoff = valid_utc(CUTOFF)
    check(cutoff is not None, "the offer end date is valid")
    results: list[dict] = []
    totals_payloads: list[dict] = []

    async with httpx.AsyncClient(
        verify=tls_context(), timeout=5, follow_redirects=False
    ) as client:
        http = {
            member: TracedClient(member, client, trace)
            for member in ("university", "tours")
        }

        trace.note("1. Discovery: each consumer reads the provider version and catalog")
        catalogs = {}
        for member in ("university", "tours"):
            connector = ConnectorClient(member, apps[member].state.jwt, http[member])
            catalogs[member] = await connector.catalog(BASE_URLS["ngo"])
            dataset_ids = {dataset["@id"] for dataset in catalogs[member]["dataset"]}
            check(
                dataset_ids == {"nest-totals", "nest-locations"},
                f"{member} sees both offers in the catalog",
            )

        trace.note("")
        trace.note("2. Nest totals: both consumers get the open dataset and complete")
        for member in ("university", "tours"):
            result, provider_pid, payload = await successful_pull(
                apps, http, member, catalogs[member], "nest-totals", "totals"
            )
            totals_payloads.append(payload)
            check(
                await complete(apps[member], provider_pid),
                f"{member} completes the totals transfer",
            )
            result["transfer"] = "COMPLETED"
            results.append(result)

        trace.note("")
        trace.note("3. Nest locations: the tour company is refused")
        transfers_before = ngo.state.database.transfer_count()
        refused = await finish_negotiation(
            apps, http, "tours", offered_offer(catalogs["tours"], "nest-locations"),
            "TERMINATED", "tours locations negotiation terminated",
        )
        check(
            ngo.state.database.transfer_count() == transfers_before,
            "tours locations has no transfer",
        )
        results.append(
            {
                "consumer": "tours", "dataset": "nest-locations",
                "negotiation": refused["state"], "transfer": None, "reads": [],
            }
        )

        trace.note("")
        trace.note("4. Nest locations: the university reads once and keeps the transfer open")
        locations_result, locations_pid, locations_payload = await successful_pull(
            apps, http, "university", catalogs["university"], "nest-locations", "locations"
        )
        results.append(locations_result)
        check(
            ngo.state.database.get_transfer(provider_pid=locations_pid)["state"]
            == "STARTED",
            "university locations transfer stays STARTED",
        )
        check(
            sum(result["reads"].count(200) for result in results) == 3,
            "exactly three reads returned 200 before the end date",
        )

        trace.note("")
        trace.note("5. Move only the provider policy clock one second past the end date")
        ngo.state.clock = lambda: cutoff + timedelta(seconds=1)
        provider_row = ngo.state.database.get_transfer(provider_pid=locations_pid)
        check(
            provider_row["token_expires"] > ngo.state.token_clock().timestamp(),
            "the data token is still valid",
        )
        denied = await read(apps["university"], locations_pid, http["university"])
        check(
            denied is not None and denied.status_code == 404,
            "the read after the end date is denied",
        )
        locations_result["reads"].append(denied.status_code)

        check(
            sum(result["reads"].count(404) for result in results) == 1,
            "exactly one read returned 404",
        )
        check(
            sum(result["negotiation"] == "TERMINATED" for result in results) == 1,
            "exactly one negotiation was terminated",
        )
        provider_log = last_data_read(ngo.state.database)
        consumer_log = last_data_read(apps["university"].state.database)
        check(
            provider_log["detail"] == "policy expired",
            "the provider logged policy expired",
        )
        check(consumer_log["detail"] == "refused", "the university logged refused")
        for payload in totals_payloads:
            rows = payload["results"]
            check(
                payload["total"] == 21 and len(rows) == 21,
                "all 21 totals rows are returned",
            )
            check(
                all(row.get("source_section") and row.get("spatial_scope") for row in rows),
                "every totals row has a source and a scope",
            )
        points = locations_payload["points"]
        check(len(points) == 5, "all five location points are returned")
        check(
            all(point.get("synthetic") is True for point in points),
            "every location point is synthetic",
        )

        trace.note("")
        trace.note("Results:")
        for result in results:
            trace.note(result_line(result))
        trace.note(
            f"ngo log: event={provider_log['event']} "
            f"peer={provider_log['peer']} detail={provider_log['detail']}"
        )
        trace.note(
            f"university log: event={consumer_log['event']} "
            f"peer={consumer_log['peer']} detail={consumer_log['detail']}"
        )


def main() -> None:
    with tempfile.TemporaryDirectory() as directory:
        with run_connectors(database_dir=Path(directory)) as apps:
            asyncio.run(run_story(apps))


if __name__ == "__main__":
    main()

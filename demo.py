"""Run the three local connectors in one Python process."""

import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import httpx
import uvicorn

from mini_dataspace.app import create_app
from mini_dataspace.config import BASE_URLS, ROOT, Config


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


def main() -> None:
    with run_connectors():
        with httpx.Client(verify=str(ROOT / "certs" / "ca.pem"), timeout=5) as client:
            for base_url in BASE_URLS.values():
                response = client.get(f"{base_url}/health")
                response.raise_for_status()
        print("Three connectors started; TLS verification passed.")


if __name__ == "__main__":
    main()

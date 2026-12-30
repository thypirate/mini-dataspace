import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any


class ReplayError(RuntimeError):
    pass


class Database:
    def __init__(self, path: Path):
        self.path = path
        self.condition = threading.Condition()
        with self.connect() as connection:
            connection.executescript(
                """
                PRAGMA journal_mode = WAL;
                CREATE TABLE IF NOT EXISTS jwt_replay (
                    issuer TEXT NOT NULL,
                    jti TEXT NOT NULL,
                    expires_at INTEGER NOT NULL,
                    PRIMARY KEY (issuer, jti)
                );
                CREATE TABLE IF NOT EXISTS audit (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    at TEXT NOT NULL,
                    event TEXT NOT NULL,
                    peer TEXT,
                    process_id TEXT,
                    detail TEXT
                );
                CREATE TABLE IF NOT EXISTS negotiations (
                    provider_pid TEXT NOT NULL UNIQUE,
                    consumer_pid TEXT NOT NULL UNIQUE,
                    role TEXT NOT NULL,
                    peer TEXT NOT NULL,
                    state TEXT NOT NULL,
                    offer_json TEXT NOT NULL,
                    agreement_json TEXT,
                    blocked INTEGER NOT NULL DEFAULT 0
                );
                """
            )

    def connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=5)
        connection.row_factory = sqlite3.Row
        return connection

    def insert_jti(self, issuer: str, jti: str, expires_at: int) -> None:
        try:
            with self.connect() as connection:
                connection.execute(
                    "DELETE FROM jwt_replay WHERE expires_at <= ?", (int(time.time()),)
                )
                connection.execute(
                    "INSERT INTO jwt_replay (issuer, jti, expires_at) VALUES (?, ?, ?)",
                    (issuer, jti, expires_at),
                )
        except sqlite3.IntegrityError as error:
            raise ReplayError("JWT was already used") from error

    def create_negotiation(
        self,
        provider_pid: str,
        consumer_pid: str,
        role: str,
        peer: str,
        offer: dict[str, Any],
        agreement: dict[str, Any] | None = None,
    ) -> None:
        with self.condition:
            with self.connect() as connection:
                connection.execute(
                    """INSERT INTO negotiations
                    (provider_pid, consumer_pid, role, peer, state, offer_json, agreement_json)
                    VALUES (?, ?, ?, ?, 'REQUESTED', ?, ?)""",
                    (
                        provider_pid,
                        consumer_pid,
                        role,
                        peer,
                        json.dumps(offer, sort_keys=True),
                        json.dumps(agreement, sort_keys=True) if agreement else None,
                    ),
                )
            self.condition.notify_all()

    def latest_negotiation(self) -> dict[str, Any] | None:
        with self.connect() as connection:
            row = connection.execute(
                "SELECT consumer_pid FROM negotiations ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
        return self.get_negotiation(consumer_pid=row["consumer_pid"]) if row else None

    def bind_provider_pid(self, consumer_pid: str, provider_pid: str) -> None:
        with self.condition:
            with self.connect() as connection:
                connection.execute(
                    "UPDATE negotiations SET provider_pid = ? WHERE consumer_pid = ?",
                    (provider_pid, consumer_pid),
                )
            self.condition.notify_all()

    def wait_for_provider_pid(self, consumer_pid: str, timeout: float = 2) -> str | None:
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                process = self.get_negotiation(consumer_pid=consumer_pid)
                if process is None or process["blocked"]:
                    return None
                if not process["provider_pid"].startswith("urn:uuid:pending-"):
                    return process["provider_pid"]
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self.condition.wait(remaining)

    def wait_for_state(
        self, provider_pid: str, current: str, timeout: float = 2
    ) -> dict[str, Any] | None:
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                process = self.get_negotiation(provider_pid=provider_pid)
                if process is None or process["state"] != current or process["blocked"]:
                    return process
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return process
                self.condition.wait(remaining)

    def get_negotiation(
        self, provider_pid: str | None = None, consumer_pid: str | None = None
    ) -> dict[str, Any] | None:
        if provider_pid is not None:
            clause, value = "provider_pid = ?", provider_pid
        else:
            clause, value = "consumer_pid = ?", consumer_pid
        with self.connect() as connection:
            row = connection.execute(
                f"SELECT * FROM negotiations WHERE {clause}", (value,)
            ).fetchone()
        if row is None:
            return None
        result = dict(row)
        result["offer"] = json.loads(result.pop("offer_json"))
        agreement = result.pop("agreement_json")
        result["agreement"] = json.loads(agreement) if agreement else None
        return result

    def transition(
        self,
        provider_pid: str,
        expected: str,
        state: str,
        at: str,
        event: str,
        agreement: dict[str, Any] | None = None,
    ) -> bool:
        with self.condition:
            with self.connect() as connection:
                cursor = connection.execute(
                    "UPDATE negotiations SET state = ?, "
                    "agreement_json = COALESCE(?, agreement_json) "
                    "WHERE provider_pid = ? AND state = ? AND blocked = 0",
                    (
                        state,
                        json.dumps(agreement, sort_keys=True) if agreement else None,
                        provider_pid,
                        expected,
                    ),
                )
                if cursor.rowcount != 1:
                    return False
                connection.execute(
                    "INSERT INTO audit (at, event, peer, process_id, detail) "
                    "SELECT ?, ?, peer, provider_pid, ? FROM negotiations WHERE provider_pid = ?",
                    (at, event, state, provider_pid),
                )
            self.condition.notify_all()
            return True

    def block_negotiation(
        self, provider_pid: str, at: str, detail: str, expected: str | None = None
    ) -> bool:
        with self.condition:
            with self.connect() as connection:
                query = (
                    "UPDATE negotiations SET blocked = 1 WHERE provider_pid = ? "
                    "AND blocked = 0 AND state NOT IN ('FINALIZED', 'TERMINATED')"
                )
                params: list[Any] = [provider_pid]
                if expected is not None:
                    query += " AND state = ?"
                    params.append(expected)
                cursor = connection.execute(query, params)
                if cursor.rowcount == 1:
                    connection.execute(
                        "INSERT INTO audit (at, event, peer, process_id, detail) "
                        "SELECT ?, 'callback_failed', peer, provider_pid, ? FROM negotiations "
                        "WHERE provider_pid = ?",
                        (at, detail, provider_pid),
                    )
            self.condition.notify_all()
            return cursor.rowcount == 1

    def wait_for_terminal(self, provider_pid: str, timeout: float = 5) -> dict[str, Any] | None:
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                process = self.get_negotiation(provider_pid=provider_pid)
                if process and (process["state"] == "TERMINATED" or process["blocked"]):
                    return process
                if process and process["state"] == "FINALIZED":
                    return process
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return process
                self.condition.wait(remaining)

    def negotiation_count(self) -> int:
        with self.connect() as connection:
            row = connection.execute("SELECT COUNT(*) AS count FROM negotiations").fetchone()
        return row["count"]

    def audit_count(self, event: str | None = None) -> int:
        with self.connect() as connection:
            if event:
                row = connection.execute(
                    "SELECT COUNT(*) AS count FROM audit WHERE event = ?", (event,)
                ).fetchone()
            else:
                row = connection.execute("SELECT COUNT(*) AS count FROM audit").fetchone()
        return row["count"]

    def audit(
        self,
        event: str,
        at: str,
        peer: str | None = None,
        process_id: str | None = None,
        detail: str = "",
    ) -> None:
        with self.connect() as connection:
            connection.execute(
                "INSERT INTO audit (at, event, peer, process_id, detail) VALUES (?, ?, ?, ?, ?)",
                (at, event, peer, process_id, detail),
            )

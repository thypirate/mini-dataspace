import json
import sqlite3
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

NEGOTIATION = "negotiation"
TRANSFER = "transfer"
TERMINAL_STATES = {
    NEGOTIATION: ("FINALIZED", "TERMINATED"),
    TRANSFER: ("COMPLETED", "TERMINATED"),
}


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
                CREATE TABLE IF NOT EXISTS processes (
                    provider_pid TEXT NOT NULL,
                    consumer_pid TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    role TEXT NOT NULL,
                    peer TEXT NOT NULL,
                    state TEXT NOT NULL,
                    offer_json TEXT,
                    agreement_json TEXT,
                    agreement_id TEXT,
                    token_hash TEXT,
                    token_expires REAL,
                    blocked INTEGER NOT NULL DEFAULT 0,
                    UNIQUE (kind, provider_pid),
                    UNIQUE (kind, consumer_pid)
                );
                CREATE UNIQUE INDEX IF NOT EXISTS processes_agreement
                ON processes(agreement_id)
                WHERE kind = 'negotiation' AND agreement_id IS NOT NULL;
                """
            )

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        """Save the changes, or undo them after an error, then close the connection."""
        connection = sqlite3.connect(self.path, timeout=5)
        try:
            connection.row_factory = sqlite3.Row
            with connection:
                yield connection
        finally:
            connection.close()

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

    def create_process(
        self,
        provider_pid: str,
        consumer_pid: str,
        kind: str,
        role: str,
        peer: str,
        *,
        offer: dict[str, Any] | None = None,
        agreement: dict[str, Any] | None = None,
        agreement_id: str | None = None,
    ) -> None:
        if agreement is not None:
            agreement_id = agreement.get("@id")
        with self.condition:
            with self.connect() as connection:
                connection.execute(
                    """INSERT INTO processes
                    (provider_pid, consumer_pid, kind, role, peer, state, offer_json,
                     agreement_json, agreement_id)
                    VALUES (?, ?, ?, ?, ?, 'REQUESTED', ?, ?, ?)""",
                    (
                        provider_pid,
                        consumer_pid,
                        kind,
                        role,
                        peer,
                        json.dumps(offer, sort_keys=True) if offer is not None else None,
                        json.dumps(agreement, sort_keys=True) if agreement else None,
                        agreement_id,
                    ),
                )
            self.condition.notify_all()

    def create_negotiation(
        self,
        provider_pid: str,
        consumer_pid: str,
        role: str,
        peer: str,
        offer: dict[str, Any],
        agreement: dict[str, Any] | None = None,
    ) -> None:
        self.create_process(
            provider_pid,
            consumer_pid,
            NEGOTIATION,
            role,
            peer,
            offer=offer,
            agreement=agreement,
        )

    def create_transfer(
        self,
        provider_pid: str,
        consumer_pid: str,
        role: str,
        peer: str,
        agreement_id: str,
    ) -> None:
        self.create_process(
            provider_pid,
            consumer_pid,
            TRANSFER,
            role,
            peer,
            agreement_id=agreement_id,
        )

    def latest_negotiation(self) -> dict[str, Any] | None:
        with self.connect() as connection:
            row = connection.execute(
                "SELECT consumer_pid FROM processes WHERE kind = ? "
                "ORDER BY rowid DESC LIMIT 1",
                (NEGOTIATION,),
            ).fetchone()
        return (
            self.get_negotiation(consumer_pid=row["consumer_pid"]) if row else None
        )

    def bind_provider_pid(
        self, consumer_pid: str, provider_pid: str, *, kind: str = NEGOTIATION
    ) -> None:
        with self.condition:
            with self.connect() as connection:
                connection.execute(
                    "UPDATE processes SET provider_pid = ? "
                    "WHERE consumer_pid = ? AND kind = ?",
                    (provider_pid, consumer_pid, kind),
                )
            self.condition.notify_all()

    def wait_for_provider_pid(
        self, consumer_pid: str, timeout: float = 2, *, kind: str = NEGOTIATION
    ) -> str | None:
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                process = self.get_process(kind, consumer_pid=consumer_pid)
                if process is None or process["blocked"]:
                    return None
                if not process["provider_pid"].startswith("urn:uuid:pending-"):
                    return process["provider_pid"]
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self.condition.wait(remaining)

    def wait_for_state(
        self,
        provider_pid: str,
        current: str,
        timeout: float = 2,
        *,
        kind: str = NEGOTIATION,
    ) -> dict[str, Any] | None:
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                process = self.get_process(kind, provider_pid=provider_pid)
                if process is None or process["state"] != current or process["blocked"]:
                    return process
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return process
                self.condition.wait(remaining)

    def get_process(
        self,
        kind: str,
        provider_pid: str | None = None,
        consumer_pid: str | None = None,
        agreement_id: str | None = None,
    ) -> dict[str, Any] | None:
        clauses = ["kind = ?"]
        values: list[Any] = [kind]
        if provider_pid is not None:
            clauses.append("provider_pid = ?")
            values.append(provider_pid)
        elif consumer_pid is not None:
            clauses.append("consumer_pid = ?")
            values.append(consumer_pid)
        elif agreement_id is not None:
            clauses.append("agreement_id = ?")
            values.append(agreement_id)
        else:
            raise ValueError("A process lookup key is required")
        query = f"SELECT * FROM processes WHERE {' AND '.join(clauses)}"
        with self.connect() as connection:
            row = connection.execute(query, values).fetchone()
        if row is None:
            return None
        result = dict(row)
        offer_json = result.pop("offer_json")
        result["offer"] = json.loads(offer_json) if offer_json is not None else None
        agreement_json = result.pop("agreement_json")
        result["agreement"] = json.loads(agreement_json) if agreement_json else None
        return result

    def get_negotiation(
        self,
        provider_pid: str | None = None,
        consumer_pid: str | None = None,
        agreement_id: str | None = None,
    ) -> dict[str, Any] | None:
        return self.get_process(
            NEGOTIATION,
            provider_pid=provider_pid,
            consumer_pid=consumer_pid,
            agreement_id=agreement_id,
        )

    def get_transfer(
        self,
        provider_pid: str | None = None,
        consumer_pid: str | None = None,
        agreement_id: str | None = None,
    ) -> dict[str, Any] | None:
        return self.get_process(
            TRANSFER,
            provider_pid=provider_pid,
            consumer_pid=consumer_pid,
            agreement_id=agreement_id,
        )

    def transition(
        self,
        provider_pid: str,
        expected: str,
        state: str,
        at: str,
        event: str,
        agreement: dict[str, Any] | None = None,
        *,
        kind: str = NEGOTIATION,
    ) -> bool:
        with self.condition:
            with self.connect() as connection:
                cursor = connection.execute(
                    "UPDATE processes SET state = ?, "
                    "agreement_json = COALESCE(?, agreement_json), "
                    "agreement_id = COALESCE(?, agreement_id) "
                    "WHERE provider_pid = ? AND kind = ? AND state = ? AND blocked = 0",
                    (
                        state,
                        json.dumps(agreement, sort_keys=True) if agreement else None,
                        agreement.get("@id") if agreement else None,
                        provider_pid,
                        kind,
                        expected,
                    ),
                )
                if cursor.rowcount != 1:
                    return False
                connection.execute(
                    "INSERT INTO audit (at, event, peer, process_id, detail) "
                    "SELECT ?, ?, peer, provider_pid, ? FROM processes "
                    "WHERE provider_pid = ? AND kind = ?",
                    (at, event, state, provider_pid, kind),
                )
            self.condition.notify_all()
            return True

    def block_process(
        self,
        provider_pid: str,
        at: str,
        detail: str,
        expected: str | None = None,
        *,
        kind: str = NEGOTIATION,
    ) -> bool:
        terminals = TERMINAL_STATES[kind]
        placeholders = ", ".join("?" for _ in terminals)
        with self.condition:
            with self.connect() as connection:
                query = (
                    "UPDATE processes SET blocked = 1 WHERE provider_pid = ? AND kind = ? "
                    f"AND blocked = 0 AND state NOT IN ({placeholders})"
                )
                params: list[Any] = [provider_pid, kind, *terminals]
                if expected is not None:
                    query += " AND state = ?"
                    params.append(expected)
                cursor = connection.execute(query, params)
                if cursor.rowcount == 1:
                    connection.execute(
                        "INSERT INTO audit (at, event, peer, process_id, detail) "
                        "SELECT ?, 'callback_failed', peer, provider_pid, ? FROM processes "
                        "WHERE provider_pid = ? AND kind = ?",
                        (at, detail, provider_pid, kind),
                    )
            self.condition.notify_all()
            return cursor.rowcount == 1

    def block_negotiation(
        self, provider_pid: str, at: str, detail: str, expected: str | None = None
    ) -> bool:
        return self.block_process(provider_pid, at, detail, expected, kind=NEGOTIATION)

    def block_transfer(
        self, provider_pid: str, at: str, detail: str, expected: str | None = None
    ) -> bool:
        return self.block_process(provider_pid, at, detail, expected, kind=TRANSFER)

    def wait_for_terminal(
        self, provider_pid: str, timeout: float = 5, *, kind: str = NEGOTIATION
    ) -> dict[str, Any] | None:
        terminals = TERMINAL_STATES[kind]
        deadline = time.monotonic() + timeout
        with self.condition:
            while True:
                process = self.get_process(kind, provider_pid=provider_pid)
                if process and (process["state"] in terminals or process["blocked"]):
                    return process
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return process
                self.condition.wait(remaining)

    def set_transfer_token(
        self, provider_pid: str, token_hash: str, token_expires: float
    ) -> bool:
        with self.condition:
            with self.connect() as connection:
                cursor = connection.execute(
                    "UPDATE processes SET token_hash = ?, token_expires = ? "
                    "WHERE provider_pid = ? AND kind = ? AND blocked = 0 "
                    "AND state = 'REQUESTED'",
                    (token_hash, token_expires, provider_pid, TRANSFER),
                )
            self.condition.notify_all()
            return cursor.rowcount == 1

    def negotiation_count(self) -> int:
        return self.process_count(NEGOTIATION)

    def transfer_count(self) -> int:
        return self.process_count(TRANSFER)

    def process_count(self, kind: str) -> int:
        with self.connect() as connection:
            row = connection.execute(
                "SELECT COUNT(*) AS count FROM processes WHERE kind = ?", (kind,)
            ).fetchone()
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

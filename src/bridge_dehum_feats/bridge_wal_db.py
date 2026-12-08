from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import sqlite3
import threading
from typing import Any, Iterator


class WalStorageReadOnlyError(RuntimeError):
    """Raised when a mutation is attempted while SQLite storage is in read-only fallback mode."""


class BridgeWalDatabase:
    """Thread-safe SQLite WAL persistence wrapper with BEGIN IMMEDIATE support and read-only fallback."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self._lock = threading.RLock()
        self.read_only_fallback = False
        self.fallback_reason = ""
        self._init_storage()

    def _init_storage(self) -> None:
        with self._lock:
            try:
                self.db_path.parent.mkdir(parents=True, exist_ok=True)
                conn = sqlite3.connect(
                    str(self.db_path),
                    timeout=3.0,
                    isolation_level=None,
                    check_same_thread=False,
                )
                try:
                    conn.execute("PRAGMA journal_mode=WAL;")
                    conn.execute("PRAGMA synchronous=NORMAL;")
                    conn.execute("PRAGMA busy_timeout=3000;")
                    conn.execute("PRAGMA foreign_keys=ON;")
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS bridge_dehum_contracts (
                            contract_id TEXT PRIMARY KEY,
                            version INTEGER NOT NULL,
                            schema_version TEXT NOT NULL,
                            spec_json TEXT NOT NULL,
                            config_hash TEXT NOT NULL,
                            is_active INTEGER NOT NULL DEFAULT 0,
                            updated_at_utc TEXT NOT NULL
                        )
                        """
                    )
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS bridge_contract_history (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            contract_id TEXT NOT NULL,
                            version INTEGER NOT NULL,
                            schema_version TEXT NOT NULL,
                            spec_json TEXT NOT NULL,
                            config_hash TEXT NOT NULL,
                            action TEXT NOT NULL,
                            recorded_at_utc TEXT NOT NULL
                        )
                        """
                    )
                finally:
                    conn.close()
                self.read_only_fallback = False
                self.fallback_reason = ""
            except (OSError, sqlite3.Error) as exc:
                self.read_only_fallback = True
                self.fallback_reason = f"{type(exc).__name__}: {exc}"

    @property
    def storage_mode(self) -> str:
        return "READ_ONLY_FALLBACK" if self.read_only_fallback else "SQLITE_WAL"

    def _connect(self) -> sqlite3.Connection:
        if self.read_only_fallback:
            raise WalStorageReadOnlyError(
                f"Storage is in READ_ONLY_FALLBACK mode ({self.fallback_reason})"
            )
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=3.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=3000;")
        return conn

    @contextmanager
    def begin_immediate(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                yield conn
                conn.execute("COMMIT")
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            finally:
                conn.close()

    def query_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(sql, params).fetchall()
                return [dict(row) for row in rows]
            finally:
                conn.close()

    def query_one(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(sql, params).fetchone()
                return dict(row) if row is not None else None
            finally:
                conn.close()

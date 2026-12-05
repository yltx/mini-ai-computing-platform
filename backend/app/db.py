"""SQLite WAL connection and atomic transaction management."""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS cluster_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS gpu_nodes (
    node_id TEXT PRIMARY KEY,
    total_gpus INTEGER NOT NULL CHECK (total_gpus > 0),
    gpu_model TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'READY' CHECK (status IN ('READY', 'CORDONED')),
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL UNIQUE,
    idempotency_key TEXT NULL UNIQUE,
    name TEXT NOT NULL,
    gpu_count INTEGER NOT NULL CHECK (gpu_count > 0),
    priority TEXT NOT NULL DEFAULT 'NORMAL' CHECK (priority IN ('LOW', 'NORMAL', 'HIGH')),
    workload_type TEXT NOT NULL DEFAULT 'training',
    status TEXT NOT NULL CHECK (status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'CANCELED')),
    assigned_node TEXT NULL REFERENCES gpu_nodes(node_id),
    assigned_gpus_json TEXT NOT NULL DEFAULT '[]',
    auto_complete_sec REAL NULL,
    version INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL,
    started_at REAL NULL,
    finished_at REAL NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS gpu_slots (
    node_id TEXT NOT NULL REFERENCES gpu_nodes(node_id),
    slot_index INTEGER NOT NULL CHECK (slot_index >= 0),
    allocated_task_id TEXT NULL REFERENCES tasks(task_id),
    allocated_at REAL NULL,
    PRIMARY KEY (node_id, slot_index)
);

CREATE TABLE IF NOT EXISTS task_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL REFERENCES tasks(task_id),
    event_type TEXT NOT NULL,
    from_status TEXT NULL,
    to_status TEXT NOT NULL,
    detail TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS scheduler_leases (
    lease_name TEXT PRIMARY KEY,
    holder_id TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    acquired_at REAL NOT NULL,
    renewed_at REAL NOT NULL,
    expires_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_status_seq ON tasks(status, seq_id);
CREATE INDEX IF NOT EXISTS idx_gpu_slots_task ON gpu_slots(allocated_task_id);
CREATE INDEX IF NOT EXISTS idx_task_events_task ON task_events(task_id, event_id);
"""


class DatabaseManager:
    """Manages SQLite WAL connections with explicit BEGIN IMMEDIATE write serialization.

    Why `isolation_level=None` + explicit `BEGIN IMMEDIATE`?
    - Standard sqlite3 implicit DEFERRED transactions allow two concurrent writers to
      acquire shared read locks first and then deadlock (`database is locked`) on upgrade.
    - `BEGIN IMMEDIATE` acquires the reserved write lock upfront (waiting up to
      `busy_timeout=10000ms`), guaranteeing serializable All-or-Nothing mutations across
      both threads and multi-process replicas sharing the database file.
    """

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._write_lock = threading.RLock()
        self._pool_lock = threading.Lock()
        self._local = threading.local()
        self._open_conns: list[sqlite3.Connection] = []

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute("PRAGMA busy_timeout = 10000")
        return conn

    def _get_thread_conn(self) -> sqlite3.Connection:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._connect()
            self._local.conn = conn
            with self._pool_lock:
                self._open_conns.append(conn)
        return conn

    def initialize(self, initial_nodes: tuple[tuple[str, int, str], ...]) -> None:
        with self._write_lock:
            conn = self._connect()
            try:
                conn.execute("PRAGMA journal_mode = WAL")
                conn.execute("PRAGMA synchronous = NORMAL")
                conn.executescript(SCHEMA_SQL)
                conn.execute("BEGIN IMMEDIATE")
                try:
                    now = time.time()
                    default_meta = {
                        "cluster_revision": "1",
                        "next_task_seq": "1",
                        "schedule_cycles_total": "0",
                        "reconcile_runs_total": "0",
                    }
                    for key, val in default_meta.items():
                        conn.execute(
                            "INSERT OR IGNORE INTO cluster_meta(key, value) VALUES (?, ?)",
                            (key, val),
                        )

                    for node_id, total_gpus, gpu_model in initial_nodes:
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO gpu_nodes(
                                node_id, total_gpus, gpu_model, status, created_at
                            )
                            VALUES (?, ?, ?, 'READY', ?)
                            """,
                            (node_id, total_gpus, gpu_model, now),
                        )
                        for slot_idx in range(total_gpus):
                            conn.execute(
                                """
                                INSERT OR IGNORE INTO gpu_slots(
                                    node_id, slot_index, allocated_task_id, allocated_at
                                )
                                VALUES (?, ?, NULL, NULL)
                                """,
                                (node_id, slot_idx),
                            )
                    conn.execute("COMMIT")
                except BaseException:
                    conn.execute("ROLLBACK")
                    raise
            finally:
                conn.close()

    def close(self) -> None:
        with self._write_lock, self._pool_lock:
            for conn in self._open_conns:
                conn.close()
            self._open_conns.clear()
            if hasattr(self._local, "conn"):
                delattr(self._local, "conn")

    @contextmanager
    def read_conn(self) -> Iterator[sqlite3.Connection]:
        yield self._get_thread_conn()

    @contextmanager
    def write_tx(self) -> Iterator[sqlite3.Connection]:
        with self._write_lock:
            conn = self._get_thread_conn()
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

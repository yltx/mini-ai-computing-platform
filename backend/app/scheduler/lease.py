"""Database-backed scheduler lease fencing for multi-replica deployment safety."""

from __future__ import annotations

import sqlite3
import time

from app.domain.models import LeaseState

PRIMARY_LEASE_NAME = "primary-gpu-scheduler"


class SchedulerLeaseManager:
    """Coordinates active scheduler leadership across multiple backend replicas.

    In multi-replica deployments, only the replica holding an unexpired lease on
    `primary-gpu-scheduler` runs background queue/timer ticks, while foreground
    mutations also verify/acquire lease or rely on optimistic CAS (`tasks.version`)
    plus unique `gpu_slots` ownership so tasks are never double-scheduled.
    """

    def __init__(self, instance_id: str, ttl_sec: float = 15.0) -> None:
        self.instance_id = instance_id
        self.ttl_sec = ttl_sec

    def try_acquire_or_renew_in_tx(
        self,
        conn: sqlite3.Connection,
        now: float | None = None,
    ) -> LeaseState:
        ts = time.time() if now is None else now
        expires_at = ts + self.ttl_sec

        row = conn.execute(
            """
            SELECT lease_name, holder_id, epoch, expires_at
            FROM scheduler_leases
            WHERE lease_name = ?
            """,
            (PRIMARY_LEASE_NAME,),
        ).fetchone()

        if row is None:
            conn.execute(
                """
                INSERT INTO scheduler_leases(
                    lease_name, holder_id, epoch, acquired_at, renewed_at, expires_at
                )
                VALUES (?, ?, 1, ?, ?, ?)
                """,
                (PRIMARY_LEASE_NAME, self.instance_id, ts, ts, expires_at),
            )
            return LeaseState(
                lease_name=PRIMARY_LEASE_NAME,
                holder_id=self.instance_id,
                epoch=1,
                expires_at=expires_at,
                is_leader=True,
            )

        holder_id = str(row["holder_id"])
        epoch = int(row["epoch"])
        current_expiry = float(row["expires_at"])

        if holder_id == self.instance_id:
            conn.execute(
                """
                UPDATE scheduler_leases
                SET renewed_at = ?, expires_at = ?
                WHERE lease_name = ? AND holder_id = ?
                """,
                (ts, expires_at, PRIMARY_LEASE_NAME, self.instance_id),
            )
            return LeaseState(
                lease_name=PRIMARY_LEASE_NAME,
                holder_id=self.instance_id,
                epoch=epoch,
                expires_at=expires_at,
                is_leader=True,
            )

        if current_expiry <= ts:
            new_epoch = epoch + 1
            cur = conn.execute(
                """
                UPDATE scheduler_leases
                SET holder_id = ?, epoch = ?, acquired_at = ?, renewed_at = ?, expires_at = ?
                WHERE lease_name = ? AND epoch = ?
                """,
                (self.instance_id, new_epoch, ts, ts, expires_at, PRIMARY_LEASE_NAME, epoch),
            )
            if cur.rowcount == 1:
                return LeaseState(
                    lease_name=PRIMARY_LEASE_NAME,
                    holder_id=self.instance_id,
                    epoch=new_epoch,
                    expires_at=expires_at,
                    is_leader=True,
                )

        return LeaseState(
            lease_name=PRIMARY_LEASE_NAME,
            holder_id=holder_id,
            epoch=epoch,
            expires_at=current_expiry,
            is_leader=False,
        )

    def read_lease(self, conn: sqlite3.Connection, now: float | None = None) -> LeaseState:
        ts = time.time() if now is None else now
        row = conn.execute(
            """
            SELECT lease_name, holder_id, epoch, expires_at
            FROM scheduler_leases
            WHERE lease_name = ?
            """,
            (PRIMARY_LEASE_NAME,),
        ).fetchone()
        if row is None:
            return LeaseState(
                lease_name=PRIMARY_LEASE_NAME,
                holder_id="",
                epoch=0,
                expires_at=0.0,
                is_leader=False,
            )
        holder_id = str(row["holder_id"])
        expires_at = float(row["expires_at"])
        return LeaseState(
            lease_name=PRIMARY_LEASE_NAME,
            holder_id=holder_id,
            epoch=int(row["epoch"]),
            expires_at=expires_at,
            is_leader=(holder_id == self.instance_id and expires_at > ts),
        )

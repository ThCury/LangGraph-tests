from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from ..lwt import was_applied
from .base import Repository, as_utc, row_value


@dataclass(frozen=True, slots=True)
class IdempotencyReservation:
    created: bool
    pipeline_run_id: UUID
    request_hash: str


@dataclass(frozen=True, slots=True)
class Lease:
    lease_id: UUID
    worker_id: str
    fence_token: int
    expires_at: datetime


class IdempotencyRepository(Repository):
    async def reserve(
        self,
        partition_id: str,
        idempotency_key: str,
        request_hash: str,
        pipeline_run_id: UUID,
        *,
        ttl_seconds: int = 86_400,
    ) -> IdempotencyReservation:
        if ttl_seconds < 1:
            raise ValueError("Idempotency TTL must be positive")
        now = datetime.now(UTC)
        result = await self.session.execute(
            f"INSERT INTO {self.table('run_request_by_idempotency')} "
            "(partition_id,idempotency_key,request_hash,pipeline_run_id,created_at,expires_at) "
            "VALUES (%s,%s,%s,%s,%s,%s) IF NOT EXISTS USING TTL %s",
            (
                partition_id, idempotency_key, request_hash, pipeline_run_id, now,
                now + timedelta(seconds=ttl_seconds), ttl_seconds,
            ),
        )
        row = result.one() if hasattr(result, "one") else next(iter(result or ()), None)
        if was_applied([row] if row is not None else []):
            return IdempotencyReservation(True, pipeline_run_id, request_hash)
        existing_hash = row_value(row, "request_hash")
        existing_run = row_value(row, "pipeline_run_id")
        if existing_hash != request_hash:
            raise ValueError("Idempotency key was already used with a different request")
        return IdempotencyReservation(False, existing_run, existing_hash)


class SequenceRepository(Repository):
    async def next_run_number(
        self, partition_id: str, pipeline_id: str, max_retries: int = 20
    ) -> int:
        table = self.table("pipeline_run_sequence_by_id")
        initial = await self.session.execute(
            f"INSERT INTO {table} (partition_id,pipeline_id,last_run_number,updated_at) "
            "VALUES (%s,%s,1,%s) IF NOT EXISTS",
            (partition_id, pipeline_id, datetime.now(UTC)),
        )
        if was_applied(initial):
            return 1
        for _ in range(max_retries):
            result = await self.session.execute(
                f"SELECT last_run_number FROM {table} WHERE partition_id=%s AND pipeline_id=%s",
                (partition_id, pipeline_id),
            )
            row = result.one() if hasattr(result, "one") else next(iter(result or ()), None)
            previous = int(row_value(row, "last_run_number", 0))
            candidate = previous + 1
            update = await self.session.execute(
                f"UPDATE {table} SET last_run_number=%s,updated_at=%s "
                "WHERE partition_id=%s AND pipeline_id=%s IF last_run_number=%s",
                (candidate, datetime.now(UTC), partition_id, pipeline_id, previous),
            )
            if was_applied(update):
                return candidate
        raise RuntimeError("Could not allocate run number after concurrent updates")


class LeaseRepository(Repository):
    async def acquire(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        worker_id: str,
        *,
        lease_seconds: int = 30,
    ) -> Lease | None:
        if lease_seconds < 1:
            raise ValueError("lease_seconds must be positive")
        now = datetime.now(UTC)
        expires = now + timedelta(seconds=lease_seconds)
        lease_id = uuid4()
        table = self.table("run_lease_by_id")
        insert = await self.session.execute(
            f"INSERT INTO {table} (partition_id,pipeline_run_id,worker_id,lease_id,fence_token,"
            "acquired_at,heartbeat_at,expires_at) VALUES (%s,%s,%s,%s,1,%s,%s,%s) IF NOT EXISTS",
            (partition_id, pipeline_run_id, worker_id, lease_id, now, now, expires),
        )
        if was_applied(insert):
            return Lease(lease_id, worker_id, 1, expires)
        result = await self.session.execute(
            f"SELECT lease_id,fence_token,expires_at FROM {table} "
            "WHERE partition_id=%s AND pipeline_run_id=%s",
            (partition_id, pipeline_run_id),
        )
        current = result.one() if hasattr(result, "one") else next(iter(result or ()), None)
        current_expiry = as_utc(row_value(current, "expires_at"))
        if current is None or current_expiry is None or current_expiry > now:
            return None
        current_id = row_value(current, "lease_id")
        current_fence = int(row_value(current, "fence_token", 0))
        takeover = await self.session.execute(
            f"UPDATE {table} SET worker_id=%s,lease_id=%s,fence_token=%s,acquired_at=%s,"
            "heartbeat_at=%s,expires_at=%s WHERE partition_id=%s AND pipeline_run_id=%s "
            "IF lease_id=%s AND fence_token=%s AND expires_at=%s",
            (
                worker_id, lease_id, current_fence + 1, now, now, expires, partition_id,
                pipeline_run_id, current_id, current_fence, current_expiry,
            ),
        )
        if was_applied(takeover):
            return Lease(lease_id, worker_id, current_fence + 1, expires)
        return None

    async def renew(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        lease: Lease,
        *,
        lease_seconds: int = 30,
    ) -> Lease | None:
        now = datetime.now(UTC)
        expires = now + timedelta(seconds=lease_seconds)
        result = await self.session.execute(
            f"UPDATE {self.table('run_lease_by_id')} SET heartbeat_at=%s,expires_at=%s "
            "WHERE partition_id=%s AND pipeline_run_id=%s IF lease_id=%s AND fence_token=%s",
            (now, expires, partition_id, pipeline_run_id, lease.lease_id, lease.fence_token),
        )
        if was_applied(result):
            return Lease(lease.lease_id, lease.worker_id, lease.fence_token, expires)
        return None

    async def release(self, partition_id: str, pipeline_run_id: UUID, lease: Lease) -> bool:
        now = datetime.now(UTC)
        result = await self.session.execute(
            f"UPDATE {self.table('run_lease_by_id')} SET heartbeat_at=%s,expires_at=%s "
            "WHERE partition_id=%s AND pipeline_run_id=%s "
            "IF lease_id=%s AND fence_token=%s",
            (
                now,
                now,
                partition_id,
                pipeline_run_id,
                lease.lease_id,
                lease.fence_token,
            ),
        )
        return was_applied(result)

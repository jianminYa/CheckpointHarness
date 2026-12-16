import asyncio
import time
from dataclasses import dataclass, field
from typing import Awaitable, Callable

JobCallback = Callable[["SchedulerLease"], Awaitable[None]]
StateCallback = Callable[[str, dict], Awaitable[None]]


@dataclass(frozen=True)
class SchedulerLease:
    key: str
    weight: int
    slot_indexes: tuple[int, ...]
    acquired_at: int
    port_start: int
    port_end: int


@dataclass
class SchedulerJob:
    key: str
    resource_class: str
    project_key: str
    project_write: bool
    enqueued_at: int
    callback: JobCallback
    on_state: StateCallback
    sequence: int
    conflict_keys: frozenset[str]
    completion: asyncio.Future[None] = field(repr=False)


class WeightedScheduler:
    """A capacity scheduler shared by Codex runs and isolated review tests."""

    def __init__(self, capacity: int, port_base: int, port_end: int) -> None:
        if capacity not in {1, 2, 3}:
            raise ValueError("scheduler capacity must be between 1 and 3")
        self.capacity = capacity
        self.port_base = port_base
        self.port_end = port_end
        self._queue: list[SchedulerJob] = []
        self._active: dict[str, tuple[SchedulerJob, SchedulerLease, asyncio.Task[None]]] = {}
        self._condition = asyncio.Condition()
        self._dispatcher: asyncio.Task[None] | None = None
        self._sequence = 0
        self._closed = False

    def _weight(self, job: SchedulerJob) -> int:
        return self.capacity if job.resource_class == "heavy" else 1

    @property
    def active_weight(self) -> int:
        return sum(lease.weight for _, lease, _ in self._active.values())

    async def start(self) -> None:
        if self._dispatcher is None:
            self._dispatcher = asyncio.create_task(
                self._dispatch_loop(), name="checkpoint-worker-scheduler"
            )

    async def shutdown(self) -> None:
        self._closed = True
        async with self._condition:
            self._condition.notify_all()
        if self._dispatcher:
            self._dispatcher.cancel()
            await asyncio.gather(self._dispatcher, return_exceptions=True)
            self._dispatcher = None
        for _, _, task in list(self._active.values()):
            if not task.done():
                task.cancel()
        await asyncio.gather(*(value[2] for value in self._active.values()), return_exceptions=True)

    async def submit(
        self,
        *,
        key: str,
        resource_class: str,
        project_key: str,
        project_write: bool,
        callback: JobCallback,
        on_state: StateCallback,
        enqueued_at: int | None = None,
        conflict_keys: set[str] | frozenset[str] | None = None,
    ) -> None:
        if resource_class not in {"light", "standard", "heavy"}:
            raise ValueError("invalid scheduler resource class")
        loop = asyncio.get_running_loop()
        async with self._condition:
            if key in self._active or any(job.key == key for job in self._queue):
                raise ValueError("scheduler job already exists")
            if self._closed:
                raise RuntimeError("scheduler is closed")
            self._sequence += 1
            job = SchedulerJob(
                key=key,
                resource_class=resource_class,
                project_key=project_key,
                project_write=project_write,
                enqueued_at=enqueued_at or int(time.time()),
                callback=callback,
                on_state=on_state,
                sequence=self._sequence,
                completion=loop.create_future(),
                conflict_keys=frozenset(conflict_keys or ()),
            )
            self._queue.append(job)
            self._queue.sort(key=lambda value: (value.enqueued_at, value.sequence))
            await self._publish_queue_locked()
            self._condition.notify_all()
        await job.completion

    async def cancel(self, key: str) -> bool:
        async with self._condition:
            for index, job in enumerate(self._queue):
                if job.key == key:
                    self._queue.pop(index)
                    if not job.completion.done():
                        job.completion.cancel()
                    await job.on_state("cancelled", {"queued": True})
                    await self._publish_queue_locked()
                    self._condition.notify_all()
                    return True
            return False

    def snapshot(self) -> dict:
        return {
            "capacity": self.capacity,
            "active_weight": self.active_weight,
            "active_jobs": len(self._active),
            "queued_jobs": len(self._queue),
            "queue": [job.key for job in self._queue],
        }

    async def _dispatch_loop(self) -> None:
        while not self._closed:
            async with self._condition:
                await self._condition.wait_for(lambda: self._closed or self._next_job_index() is not None)
                if self._closed:
                    return
                while (index := self._next_job_index()) is not None:
                    job = self._queue.pop(index)
                    lease = self._lease(job)
                    task = asyncio.create_task(self._execute(job, lease), name=f"scheduler-{job.key}")
                    self._active[job.key] = (job, lease, task)
                    await job.on_state(
                        "acquired",
                        {
                            "weight": lease.weight,
                            "active_weight": self.active_weight,
                            "slot_indexes": list(lease.slot_indexes),
                            "acquired_at": lease.acquired_at,
                            "queue_wait_seconds": max(0, lease.acquired_at - job.enqueued_at),
                            "port_range_start": lease.port_start,
                            "port_range_end": lease.port_end,
                        },
                    )
                    await self._publish_queue_locked()

    def _next_job_index(self) -> int | None:
        available = self.capacity - self.active_weight
        if available <= 0 or not self._queue:
            return None
        earliest_heavy = next(
            (i for i, job in enumerate(self._queue) if self._weight(job) == self.capacity), None
        )
        limit = earliest_heavy if earliest_heavy is not None else len(self._queue) - 1
        for index, job in enumerate(self._queue):
            if index > limit:
                break
            if self._weight(job) <= available and not self._project_conflict(job):
                return index
        if earliest_heavy is not None and earliest_heavy == 0:
            job = self._queue[0]
            if self._weight(job) <= available and not self._project_conflict(job):
                return 0
        return None

    def _project_conflict(self, job: SchedulerJob) -> bool:
        for active, _, _ in self._active.values():
            if job.conflict_keys.intersection(active.conflict_keys):
                return True
            if job.project_write and active.project_write and active.project_key == job.project_key:
                return True
        return False

    def _lease(self, job: SchedulerJob) -> SchedulerLease:
        used = {slot for _, lease, _ in self._active.values() for slot in lease.slot_indexes}
        free = tuple(index for index in range(self.capacity) if index not in used)
        weight = self._weight(job)
        indexes = free[:weight]
        if len(indexes) != weight:
            raise RuntimeError("scheduler slot accounting failed")
        block = max(8, (self.port_end - self.port_base + 1) // self.capacity)
        start = self.port_base + indexes[0] * block
        end = min(self.port_end, start + block * len(indexes) - 1)
        return SchedulerLease(job.key, weight, indexes, int(time.time()), start, end)

    async def _execute(self, job: SchedulerJob, lease: SchedulerLease) -> None:
        try:
            await job.callback(lease)
            if not job.completion.done():
                job.completion.set_result(None)
        except asyncio.CancelledError:
            if not job.completion.done():
                job.completion.cancel()
            raise
        except Exception as exc:
            if not job.completion.done():
                job.completion.set_exception(exc)
        finally:
            async with self._condition:
                self._active.pop(job.key, None)
                await job.on_state(
                    "released", {"released_at": int(time.time()), "active_weight": self.active_weight}
                )
                await self._publish_queue_locked()
                self._condition.notify_all()

    async def _publish_queue_locked(self) -> None:
        for position, job in enumerate(self._queue, start=1):
            await job.on_state(
                "queued",
                {
                    "queue_position": position,
                    "weight": self._weight(job),
                    "active_weight": self.active_weight,
                    "capacity": self.capacity,
                },
            )

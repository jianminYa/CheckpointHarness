import asyncio

import pytest

from checkpoint_harness.scheduler import SchedulerLease, WeightedScheduler


async def eventually(predicate, timeout: float = 2.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not reached")


@pytest.mark.asyncio
async def test_scheduler_capacity_two_and_third_job_waits():
    scheduler = WeightedScheduler(2, 12000, 12099)
    await scheduler.start()
    release = asyncio.Event()
    started: list[str] = []
    states: dict[str, list[tuple[str, dict]]] = {}

    def submit(key: str):
        async def run(_lease: SchedulerLease) -> None:
            started.append(key)
            await release.wait()

        async def state(kind: str, payload: dict) -> None:
            states.setdefault(key, []).append((kind, payload))

        return asyncio.create_task(
            scheduler.submit(
                key=key,
                resource_class="standard",
                project_key=key,
                project_write=True,
                callback=run,
                on_state=state,
            )
        )

    jobs = [submit("one"), submit("two"), submit("three")]
    await eventually(lambda: len(started) == 2 and scheduler.snapshot()["queued_jobs"] == 1)
    assert set(started) == {"one", "two"}
    assert any(kind == "queued" and payload["queue_position"] == 1 for kind, payload in states["three"])
    release.set()
    await asyncio.gather(*jobs)
    await scheduler.shutdown()
    assert "three" in started


@pytest.mark.asyncio
async def test_scheduler_same_project_write_mutex_but_analyze_can_overlap():
    scheduler = WeightedScheduler(2, 12100, 12199)
    await scheduler.start()
    release = asyncio.Event()
    started: list[str] = []

    async def state(_kind: str, _payload: dict) -> None:
        return None

    def submit(key: str, write: bool):
        async def run(_lease: SchedulerLease) -> None:
            started.append(key)
            await release.wait()

        return asyncio.create_task(
            scheduler.submit(
                key=key,
                resource_class="standard",
                project_key="same-project",
                project_write=write,
                callback=run,
                on_state=state,
            )
        )

    write_one, write_two, analyze = (
        submit("write-one", True),
        submit("write-two", True),
        submit("analyze", False),
    )
    await eventually(lambda: len(started) == 2)
    assert set(started) == {"write-one", "analyze"}
    release.set()
    await asyncio.gather(write_one, write_two, analyze)
    await scheduler.shutdown()
    assert started[-1] == "write-two"


@pytest.mark.asyncio
async def test_scheduler_heavy_is_exclusive_and_blocks_younger_jobs():
    scheduler = WeightedScheduler(2, 12200, 12299)
    await scheduler.start()
    releases = {key: asyncio.Event() for key in ("first", "heavy", "young")}
    started: list[str] = []

    async def state(_kind: str, _payload: dict) -> None:
        return None

    def submit(key: str, resource: str):
        async def run(_lease: SchedulerLease) -> None:
            started.append(key)
            await releases[key].wait()

        return asyncio.create_task(
            scheduler.submit(
                key=key,
                resource_class=resource,
                project_key=key,
                project_write=False,
                callback=run,
                on_state=state,
            )
        )

    first = submit("first", "light")
    await eventually(lambda: started == ["first"])
    heavy = submit("heavy", "heavy")
    young = submit("young", "light")
    await asyncio.sleep(0.05)
    assert started == ["first"]
    releases["first"].set()
    await eventually(lambda: started == ["first", "heavy"])
    assert scheduler.snapshot()["active_weight"] == 2
    releases["heavy"].set()
    await eventually(lambda: started[-1] == "young")
    releases["young"].set()
    await asyncio.gather(first, heavy, young)
    await scheduler.shutdown()


@pytest.mark.asyncio
async def test_scheduler_queued_cancel_releases_no_slot():
    scheduler = WeightedScheduler(1, 12300, 12399)
    await scheduler.start()
    release = asyncio.Event()
    started: list[str] = []

    async def state(_kind: str, _payload: dict) -> None:
        return None

    async def running(_lease: SchedulerLease) -> None:
        started.append("running")
        await release.wait()

    async def queued(_lease: SchedulerLease) -> None:
        started.append("queued")

    first = asyncio.create_task(
        scheduler.submit(
            key="running",
            resource_class="light",
            project_key="a",
            project_write=False,
            callback=running,
            on_state=state,
        )
    )
    await eventually(lambda: started == ["running"])
    second = asyncio.create_task(
        scheduler.submit(
            key="queued",
            resource_class="light",
            project_key="b",
            project_write=False,
            callback=queued,
            on_state=state,
        )
    )
    await eventually(lambda: scheduler.snapshot()["queued_jobs"] == 1)
    assert await scheduler.cancel("queued") is True
    with pytest.raises(asyncio.CancelledError):
        await second
    release.set()
    await first
    await scheduler.shutdown()
    assert started == ["running"]

"""Faults at the Codex, Worker and client boundaries. All repositories are disposable."""

import asyncio
import json
import os
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from test_agent_worker import (
    _completed_initial,
    _continue,
    git,
    headers,
)
from test_patch_review import (
    _create_worker_review,
    _worker_headers,
)

from checkpoint_harness.client import PatchWorkerClient
from checkpoint_harness.models import TestProfile as Profile


def _export(name, value):
    if root := os.getenv("CHECKPOINT_EVAL_DIR"):
        dest = Path(root)
        dest.mkdir(parents=True, exist_ok=True)
        (dest / (name + ".json")).write_text(json.dumps(value, indent=2) + "\n")


def _inject(executable):
    marker = executable.parent / "fault_confirmed"
    change = f"""    pathlib.Path("README.md").write_text("partial-edit")
    pathlib.Path("hello.txt").write_text("partial-edit")
    pathlib.Path("残留.txt").write_text("partial-edit")
    pathlib.Path({str(marker)!r}).touch()
    print('{{"type":"worker.checkpoint_restored"}}', flush=True)
"""
    anchor = '    print("resume unavailable"'
    executable.write_text(executable.read_text().replace(anchor, change + anchor))
    return marker


@pytest.mark.parametrize("mode", ["clean", "restart", "checkpoint"])
def test_partial_resume(worker_context, source_bundle, mode, monkeypatch):
    settings, app, client = worker_context
    storage = app.state.worker_storage
    marker = _inject(Path(settings.worker_codex_executable))
    start = time.monotonic()
    payload, _ = _completed_initial(client, source_bundle)
    tid = payload["task_id"]
    tasks = [tid]
    if mode == "restart":
        # Same failure, but discard the task when the recovery decision is reached.
        async def discard(*args):
            raise RuntimeError("benchmark restart from base")

        with monkeypatch.context() as m:
            m.setattr(app.state.worker_runner, "_checked_restore", discard)
            _, failed = _continue(client, tid, 2, "FAIL_RESUME APPEND_FILE")
            assert failed["status"] == "failed" and marker.exists()
        payload, _ = _completed_initial(client, source_bundle)
        tid = payload["task_id"]
        tasks.append(tid)
    prompt = "FAIL_RESUME APPEND_FILE" if mode == "checkpoint" else "APPEND_FILE"
    rid, second = _continue(client, tid, 2, prompt)
    elapsed = time.monotonic() - start
    result = client.get(f"/tasks/{tid}/runs/{rid}/result", headers=headers()).json()
    repo = settings.task_root / tid / "repo"
    assert marker.exists() == (mode != "clean")
    assert second["status"] == "completed"
    assert (repo / "hello.txt").read_text() == "hello-agent-worker\ncontinued\n"
    assert (repo / "README.md").read_text() == "worker fixture\n"
    assert not (repo / "残留.txt").exists()
    for patch in ["changes_patch", "run_patch"]:
        assert "partial-edit" not in result[patch] and "continued" in result[patch]
    assert git(source_bundle[0], "status", "--porcelain") == ""
    assert git(source_bundle[0], "rev-parse", "HEAD") == source_bundle[1]
    events = [event for task in tasks for event in storage.events(task)]
    calls = sum(event.event_type == "worker.running" for event in events)
    assert calls == {"clean": 2, "restart": 4, "checkpoint": 3}[mode]
    if mode == "checkpoint":
        assert result["resume_strategy"] == "fresh_exec_with_context"
        (restored,) = [e for e in events if e.event_type == "worker.checkpoint_restored"]
        assert restored.payload["checkpoint"] == storage.load_run(tid, rid).start_checkpoint
        assert restored.payload["tree"] == git(
            repo, "rev-parse", restored.payload["checkpoint"] + "^{tree}"
        )
        keys = {
            "checkpoint",
            "tree",
            "model",
            "harness",
            "workspace",
            "decision",
            "outcome",
            "resume",
            "status",
        }
        _export(
            "trace",
            [
                dict(
                    seq=e.seq,
                    run=e.run_number,
                    event=e.event_type,
                    **{k: v for k, v in e.payload.items() if k in keys},
                )
                for e in events
                if e.event_type.startswith("worker.")
            ],
        )
    _export(mode, dict(mode=mode, calls=calls, accepted=True, seconds=round(elapsed, 3), tokens=None))


@pytest.mark.parametrize("fault", ["partial", "missing", "head_moved"])
def test_restart_blocks_uncertain_edits(worker_context, source_bundle, fault):
    settings, app, client = worker_context
    storage = app.state.worker_storage
    payload, _ = _completed_initial(client, source_bundle)
    tid = payload["task_id"]
    rid, _ = _continue(client, tid, 2, "APPEND_FILE")
    repo = settings.task_root / tid / "repo"
    residue = repo / "partial.txt"
    residue.write_text("inspect me")
    if fault == "head_moved":
        git(
            repo,
            "-c",
            "user.name=Test",
            "-c",
            "user.email=t@example.org",
            "commit",
            "--allow-empty",
            "-qm",
            "moved",
        )
    if fault == "missing":
        storage.update_run(tid, rid, start_checkpoint="0" * 40)
    storage.update_run(tid, rid, status="running")
    storage.update(tid, status="running")
    storage.initialize()
    for _ in range(2):
        client.portal.call(app.state.worker_runner.recover)
    (check,) = [e for e in storage.events(tid) if e.event_type == "worker.recovery_checked"]
    assert check.payload["workspace"] == ("diverged" if fault == "partial" else "unverified")
    assert check.payload["outcome"] == "unknown" and not storage.load(tid).codex_thread_id
    status = client.get(f"/tasks/{tid}", headers=headers()).json()
    assert not status["continuable"] and status["continuation_block_reason"]
    assert not client.get(f"/tasks/{tid}/runs/{rid}/result", headers=headers()).json()["changes_patch"]
    assert (
        client.post(
            f"/tasks/{tid}/runs",
            headers=headers(),
            json={
                "run_id": str(uuid.uuid4()),
                "run_number": 3,
                "prompt": "continue",
                "effective_prompt": "continue",
                "timeout_seconds": 60,
            },
        ).status_code
        == 409
    )
    path = f"/tasks/{tid}/runs/{rid}/rollback"
    result = client.post(path, json={}, headers=headers())
    if fault == "partial":
        assert result.status_code == 200, result.text
        assert not residue.exists() and (repo / "hello.txt").read_text() == "hello-agent-worker\n"
        assert storage.load(tid).rollback_requires_fresh
        assert client.post(path, json={}, headers=headers()).json() == result.json()
    else:
        assert result.status_code == 409 and residue.read_text() == "inspect me"
        assert storage.load(tid).status == "interrupted"


@pytest.mark.parametrize("fault", ["receipt", "missing", "stale", "dirty"])
def test_reconcile_without_repeating_test(review_worker, tmp_path, fault):
    _, client = review_worker
    storage = client.app.state.worker_storage
    rid, _ = _create_worker_review(client, tmp_path)
    base = f"/reviews/{rid}"
    assert client.post(base + "/validate", json={}, headers=_worker_headers()).status_code == 200
    request = dict(
        attempt_id=uuid.uuid4().hex,
        profile="quick",
        timeout_seconds=20,
        commands=[{"arguments": ["python3", "--version"]}],
        validation_only=False,
    )
    response = client.post(base + "/test", json=request, headers=_worker_headers())
    assert response.json()["test_status"] == "passed"
    root = storage.review_dir(rid)
    receipt = root / "test-receipt.json"
    if fault == "missing":
        receipt.unlink()
    if fault == "stale":
        data = json.loads(receipt.read_text())
        data["test_attempt"] = uuid.uuid4().hex
        receipt.write_text(json.dumps(data))
    if fault == "dirty":
        (root / "repo" / "README.md").write_text("changed")
    storage.update_review(
        rid, status="testing", test_status="running", test_exit_code=None, test_summary=""
    )
    storage.initialize()
    for _ in range(2):
        client.portal.call(client.app.state.review_runner.recover)
    review = client.get(base, headers=_worker_headers()).json()
    assert review["test_status"] == ("passed" if fault == "receipt" else "unknown")
    repeat = client.post(base + "/test", json=request, headers=_worker_headers())
    assert repeat.status_code == (200 if fault == "receipt" else 409)
    kinds = [event["event_type"] for event in storage.review_events(rid)]
    assert kinds.count("review.test_started") == kinds.count("review.reconciled") == 1


@pytest.mark.parametrize("stale", [False, True])
def test_lost_http_response(stale):
    calls = []
    result = dict(review_id="r", test_profile="quick", test_status="passed")

    def handler(request):
        calls.append(request.method)
        if request.method == "POST":
            result["test_attempt"] = "stale" if stale else json.loads(request.content)["attempt_id"]
            raise httpx.ReadError("lost reply")
        return httpx.Response(200, json=result)

    worker = PatchWorkerClient(SimpleNamespace(agent_worker_url="http://worker"))
    worker.client = lambda **kwargs: httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url=worker.base
    )
    profile = Profile(id="quick", label="Quick", timeout_seconds=10, commands=[], validation_only=True)
    value = asyncio.run(worker.test("r", profile))
    assert value["test_status"] == ("unknown" if stale else "passed")
    assert calls == ["POST", "GET"]

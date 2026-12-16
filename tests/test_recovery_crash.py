"""Kill only a disposable child Worker at either side of the receipt write."""

import multiprocessing
import os
import signal
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from test_patch_review import TOKEN, _create_worker_review, _worker_headers

from checkpoint_harness import review_runner
from checkpoint_harness.config import WorkerSettings
from checkpoint_harness.main import create_worker_app


def _client(root):
    settings = WorkerSettings(
        worker_shared_secret=TOKEN,
        worker_data_dir=str(root / "data"),
        worker_environment_dir=str(root / "env.d"),
        worker_codex_executable=str(root / "codex"),
    )
    return TestClient(create_worker_app(settings), client=("127.0.0.1", 45111))


def _run_until_receipt(root, rid, request, phase):
    assert multiprocessing.parent_process() is not None
    write = review_runner.safe_json_dump

    def interrupt(path, value):
        if path.name != "test-receipt.json":
            return write(path, value)
        if phase == "after":
            write(path, value)
        os.kill(os.getpid(), signal.SIGKILL)

    review_runner.safe_json_dump = interrupt
    with _client(root) as worker:
        worker.post(f"/reviews/{rid}/test", headers=_worker_headers(), json=request)
    raise AssertionError("receipt boundary was never reached")


@pytest.mark.parametrize("phase", ["before", "after"])
@pytest.mark.parametrize("success", [True, False])
def test_reboot_at_receipt_boundary(tmp_path: Path, phase: str, success: bool):
    env = tmp_path / "env.d"
    env.mkdir()
    (env / "default.env").touch()
    executable = tmp_path / "codex"
    executable.write_text("#!/bin/sh\nexit 1\n")
    executable.chmod(0o700)
    with _client(tmp_path) as worker:
        rid, _ = _create_worker_review(worker, tmp_path)
        url = f"/reviews/{rid}"
        assert worker.post(url + "/validate", headers=_worker_headers(), json={}).status_code == 200

    request = {
        "attempt_id": uuid.uuid4().hex,
        "profile": "local",
        "commands": [{"arguments": ["python3", "--version" if success else "missing_test.py"]}],
        "timeout_seconds": 20,
        "validation_only": False,
    }
    child = multiprocessing.get_context("spawn").Process(
        target=_run_until_receipt, args=(tmp_path, rid, request, phase)
    )
    child.start()
    child.join(timeout=30)
    if child.is_alive():
        child.kill()
        child.join()
        pytest.fail("timed out before injected crash")
    assert child.exitcode == -signal.SIGKILL
    expected = "unknown" if phase == "before" else ("passed" if success else "failed")
    for _ in range(2):
        with _client(tmp_path) as worker:
            state = worker.get(url, headers=_worker_headers()).json()
            assert state["test_status"] == expected and state["test_attempt"] == request["attempt_id"]
            retry = worker.post(url + "/test", headers=_worker_headers(), json=request)
            assert retry.status_code == (409 if expected == "unknown" else 200)
            events = worker.get(url + "/events", headers=_worker_headers()).json()["events"]
            commands = [row for row in events if row["event_type"] == "review.test_command"]
            assert len(commands) == 1 and (commands[0]["payload"]["exit_code"] == 0) == success
            assert sum(row["event_type"] == "review.reconciled" for row in events) == 1

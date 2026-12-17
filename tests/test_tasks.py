"""Use distinct interpreters to exercise real persistence, detached workers and approvals."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from checkpoint_harness.cli import example
from checkpoint_harness.config import ClientSettings
from checkpoint_harness.delivery import GitProjectService


@pytest.fixture
def command(tmp_path):
    def invoke(*args, reply="", ok=True):
        res = subprocess.run(
            [sys.executable, "-m", "checkpoint_harness.cli", *args],
            input=reply,
            capture_output=True,
            text=True,
            timeout=25,
            env={
                **os.environ,
                "CH_HOME": str(tmp_path / "state"),
                "PATH": str(tmp_path) + ":" + os.environ["PATH"],
            },
        )
        assert (res.returncode == 0) == ok, (res.stdout, res.stderr)
        return (res.stdout if ok else res.stderr).strip()

    return invoke


def test_detached_demo_review_rollback_and_delivery(command, tmp_path):
    tid = command("submit", "--demo")
    assert json.loads(command("wait", tid[:8]))["turn"] == 2
    assert json.loads(command("list", "--json"))[0]["status"] == "ready"
    events = list(map(json.loads, command("trace", tid).splitlines()))
    assert [r["timestamp_ns"] for r in events] == sorted(r["timestamp_ns"] for r in events)
    (restored,) = [e for e in events if e["event"] == "worker.checkpoint_restored"]
    assert restored["tree"] == next(e for e in events if e["event"] == "worker.finished")["tree"]
    assert "price.py" in command("answer", tid)
    command("verify", tid)
    command("rollback", tid)
    assert "max(0," not in command("diff", tid)
    assert "tree" not in json.loads(command("status", tid))
    assert "Cannot accept" in command("accept", tid, reply="yes\n", ok=False)
    command("resume", tid)
    assert json.loads(command("wait", tid))["turn"] == 3
    command("verify", tid)
    assert "Declined" in command("accept", tid, reply="no\n")
    assert "accepted" in command("accept", tid, reply="yes\n")
    assert "Already delivered" in command("accept", tid, reply="yes\n", ok=False)
    assert "max(0," in (tmp_path / "state/jobs" / tid / "example/price.py").read_text()


def test_receipt_loss_is_not_a_pass(command, tmp_path):
    tid = command("submit", "--demo")
    command("wait", tid)
    command("verify", tid)
    root = tmp_path / "state/jobs" / tid
    manifest = json.loads((root / "job.json").read_text())
    review = root / "worker/reviews" / manifest["review"]
    (review / "test-receipt.json").unlink()
    command("accept", tid, reply="yes\n", ok=False)
    manifest["status"] = "verifying"
    (root / "job.json").write_text(json.dumps(manifest))
    state = json.loads((review / "metadata.json").read_text())
    state.update(status="testing", test_status="running")
    (review / "metadata.json").write_text(json.dumps(state))
    assert json.loads(command("status", tid))["status"] == "interrupted"
    assert "No conclusive" in command("reconcile", tid, ok=False)
    assert "retry" in command("verify", tid, ok=False)
    assert command("trace", tid).count("review.test_started") == 1
    assert "verified" in command("verify", tid, "--retry")


def test_submit_real_repository_and_refuse_stale_source(command, tmp_path):
    git = GitProjectService(
        ClientSettings(str(tmp_path), str(tmp_path / "trees"), str(tmp_path / "locks"))
    )
    repo, _ = example(tmp_path, git)
    before = git.inspect_source(str(repo))
    tid = command("submit", str(repo), "Set the unit price to three.")
    assert json.loads(command("wait", tid))["status"] == "ready"
    assert git.inspect_source(str(repo)) == before
    command("resume", tid, "Clamp negative quantities to zero.")
    command("wait", tid)
    command("verify", tid, "verify.py")
    git.run(repo, "switch", "-c", "moved")
    command("accept", tid, reply="yes\n", ok=False)
    assert (repo / "price.py").read_text().strip().endswith("return n")


def test_detached_worker_crash_requires_rollback(command, tmp_path):
    import signal
    import time

    git = GitProjectService(
        ClientSettings(str(tmp_path), str(tmp_path / "trees"), str(tmp_path / "locks"))
    )
    repo, stub = example(tmp_path, git)
    tid = command("submit", str(repo), "Set the unit price to three.")
    command("wait", tid)
    original = stub.read_text()
    stub.write_text(
        "#!/usr/bin/env python3\nfrom pathlib import Path\nimport time\nPath('price.py').write_text('unfinished')\ntime.sleep(2)\n"
    )
    command("resume", tid, "Clamp negative quantities to zero.")
    root = tmp_path / "state/jobs" / tid
    path = root / "worker/tasks" / tid / "repo/price.py"
    limit = time.monotonic() + 10
    while path.read_text() != "unfinished":
        assert time.monotonic() < limit
        time.sleep(0.03)
    pid = json.loads((root / "job.json").read_text())["owner_pid"]
    # Target only our detached test driver, identified by its unique temporary job directory.
    assert str(root).encode() in (Path(f"/proc/{pid}/cmdline")).read_bytes().split(b"\0")
    os.kill(pid, signal.SIGKILL)
    assert json.loads(command("status", tid))["status"] == "interrupted"
    command("resume", tid, "do not use uncertain edits", ok=False)
    time.sleep(2.1)
    stub.write_text(original)
    command("rollback", tid)
    assert "n * 3" in path.read_text()
    command("resume", tid)
    assert json.loads(command("wait", tid))["status"] == "ready"
    assert "max(0," in command("diff", tid)


def test_report_escapes_task_and_script_content(command, tmp_path):
    git = GitProjectService(
        ClientSettings(str(tmp_path), str(tmp_path / "trees"), str(tmp_path / "locks"))
    )
    repo, _ = example(tmp_path, git)
    tid = command("submit", str(repo), "<em>change price</em>")
    command("wait", tid)
    report = tmp_path / "report.html"
    command("report", "--output", str(report))
    html = report.read_text()
    assert "&lt;em&gt;change price&lt;/em&gt;" in html and "<em>change price" not in html
    assert "Cumulative patch" in html and "n * 3" in html
    command("report", "--output", str(report), ok=False)

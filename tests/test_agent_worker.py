import hashlib
import subprocess
import time
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from checkpoint_harness.config import WorkerSettings
from checkpoint_harness.main import create_worker_app
from checkpoint_harness.models import WorkerTaskRecord
from checkpoint_harness.storage import WorkerStorage

TOKEN = "worker-test-token-that-is-long-enough-123456"


def git(repo: Path, *arguments: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *arguments],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    return result.stdout.strip()


@pytest.fixture
def worker_context(tmp_path: Path):
    executable = tmp_path / "codex"
    executable.write_text(
        """#!/usr/bin/env python3
import json, pathlib, sys, time
prompt = sys.stdin.read()
if "resume" in sys.argv and "FAIL_RESUME" in prompt:
    print("resume unavailable", file=sys.stderr, flush=True)
    raise SystemExit(2)
print(json.dumps({"type":"thread.started","thread_id":"worker-test-thread"}), flush=True)
print(json.dumps({"type":"turn.started"}), flush=True)
if "APPEND_FILE" in prompt:
    path = pathlib.Path("hello.txt")
    path.write_text(path.read_text() + "continued\\n")
elif "CREATE_FILE" in prompt or "ANALYZE_MODIFY" in prompt:
    pathlib.Path("hello.txt").write_text("hello-agent-worker\\n")
if "CREATE_IGNORED" in prompt:
    pathlib.Path(".gitignore").write_text("cache/\\n")
    pathlib.Path("cache").mkdir(exist_ok=True)
    pathlib.Path("cache/runtime.txt").write_text("keep ignored\\n")
if "SLEEP" in prompt:
    time.sleep(5)
answer = "worker completed"
if "WAIT_FOR_INPUT" in prompt:
    answer += '\\n<CHECKPOINT_AGENT_STATUS>\\n{"status":"waiting_for_input","question":"<b>请提供代号</b>"}\\n</CHECKPOINT_AGENT_STATUS>'
print(json.dumps({"type":"item.completed","item":{"type":"agent_message","text":answer}}), flush=True)
print(json.dumps({"type":"turn.completed"}), flush=True)
""",
        encoding="utf-8",
    )
    executable.chmod(0o755)
    environment_dir = tmp_path / "env.d"
    environment_dir.mkdir()
    for name in ("default",):
        (environment_dir / f"{name}.env").write_text("", encoding="utf-8")
    settings = WorkerSettings(
        worker_shared_secret=TOKEN,
        worker_data_dir=str(tmp_path / "data"),
        worker_codex_executable=str(executable),
        worker_codex_version="test-codex",
        worker_codex_provider="test_provider",
        worker_codex_base_url="https://api.example.invalid/v1",
        worker_environment_dir=str(environment_dir),
        worker_timeout_scale=0.01,
    )
    app = create_worker_app(settings)
    with TestClient(app, client=("127.0.0.1", 41000)) as client:
        yield settings, app, client


@pytest.fixture
def source_bundle(tmp_path: Path):
    repo = tmp_path / "source"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "config", "user.name", "Worker Test")
    git(repo, "config", "user.email", "worker@example.invalid")
    (repo / "README.md").write_text("worker fixture\n", encoding="utf-8")
    git(repo, "add", "README.md")
    git(repo, "commit", "-qm", "fixture")
    commit = git(repo, "rev-parse", "HEAD")
    bundle = tmp_path / "source.bundle"
    git(repo, "bundle", "create", str(bundle), "HEAD")
    content = bundle.read_bytes()
    return repo, commit, content, hashlib.sha256(content).hexdigest()


def headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN}"}


def create_payload(commit: str, content: bytes, digest: str, **changes) -> dict:
    payload = {
        "task_id": str(uuid.uuid4()),
        "prompt": "CREATE_FILE",
        "mode": "workspace",
        "environment_template": "default",
        "timeout_seconds": 60,
        "source_commit": commit,
        "bundle_sha256": digest,
        "bundle_size": len(content),
    }
    payload.update(changes)
    return payload


def upload(client: TestClient, payload: dict, content: bytes, digest: str | None = None):
    created = client.post("/tasks", json=payload, headers=headers())
    assert created.status_code == 201, created.text
    return client.post(
        f"/tasks/{payload['task_id']}/bundle",
        content=content,
        headers={
            **headers(),
            "Content-Type": "application/octet-stream",
            "X-Bundle-Sha256": digest or payload["bundle_sha256"],
        },
    )


def wait_status(client: TestClient, task_id: str, expected: set[str], timeout: float = 5) -> dict:
    deadline = time.monotonic() + timeout
    value: dict = {}
    while time.monotonic() < deadline:
        response = client.get(f"/tasks/{task_id}", headers=headers())
        assert response.status_code == 200
        value = response.json()
        if value["status"] in expected:
            return value
        time.sleep(0.02)
    raise AssertionError(f"worker task did not reach {expected}: {value}")


def wait_run(
    client: TestClient, task_id: str, run_id: str, expected: set[str], timeout: float = 5
) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = client.get(f"/tasks/{task_id}/runs/{run_id}", headers=headers())
        assert response.status_code == 200
        value = response.json()
        if value["status"] in expected:
            return value
        time.sleep(0.02)
    raise AssertionError(f"worker run did not reach {expected}")


def test_worker_health_requires_authentication(worker_context):
    _settings, _app, client = worker_context
    assert client.get("/health").status_code == 401
    assert client.get("/health", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.get("/health", headers=headers()).json()["status"] == "ready"


def test_worker_rejects_non_loopback(worker_context):
    settings, _app, _client = worker_context
    app = create_worker_app(settings)
    with TestClient(app, client=("203.0.113.8", 40000)) as external:
        assert external.get("/health", headers=headers()).status_code == 403


def test_worker_rejects_path_traversal_and_arbitrary_fields(worker_context, source_bundle):
    _settings, _app, client = worker_context
    _repo, commit, content, digest = source_bundle
    assert client.get("/tasks/../../etc/passwd", headers=headers()).status_code in {404, 422}
    payload = create_payload(
        commit, content, digest, cwd="/home/example", executable="/bin/bash", environment={"X": "Y"}
    )
    assert client.post("/tasks", json=payload, headers=headers()).status_code == 422


def test_bundle_hash_and_size_are_enforced(worker_context, source_bundle):
    _settings, _app, client = worker_context
    _repo, commit, content, digest = source_bundle
    payload = create_payload(commit, content, digest)
    response = upload(client, payload, content + b"changed")
    assert response.status_code == 422


def test_invalid_bundle_fails_without_running_codex(worker_context, source_bundle):
    _settings, _app, client = worker_context
    _repo, commit, _content, _digest = source_bundle
    content = b"not a git bundle"
    digest = hashlib.sha256(content).hexdigest()
    payload = create_payload(commit, content, digest)
    assert upload(client, payload, content).status_code == 200
    assert (
        client.post(f"/tasks/{payload['task_id']}/start", json={}, headers=headers()).status_code == 202
    )
    result = wait_status(client, payload["task_id"], {"failed"})
    assert "bundle" in result["error_summary"].lower() or result["error_summary"]


def test_source_commit_mismatch_fails(worker_context, source_bundle):
    _settings, _app, client = worker_context
    _repo, _commit, content, digest = source_bundle
    payload = create_payload("0" * 40, content, digest)
    assert upload(client, payload, content).status_code == 200
    client.post(f"/tasks/{payload['task_id']}/start", json={}, headers=headers())
    assert wait_status(client, payload["task_id"], {"failed"})["status"] == "failed"


def test_workspace_clone_and_patch(worker_context, source_bundle):
    settings, _app, client = worker_context
    source, commit, content, digest = source_bundle
    payload = create_payload(commit, content, digest)
    assert upload(client, payload, content).status_code == 200
    assert (
        client.post(f"/tasks/{payload['task_id']}/start", json={}, headers=headers()).status_code == 202
    )
    assert wait_status(client, payload["task_id"], {"completed"})["status"] == "completed"
    result = client.get(f"/tasks/{payload['task_id']}/result", headers=headers()).json()
    assert "hello.txt" in result["changed_files"]
    assert "hello-agent-worker" in result["changes_patch"]
    assert not (source / "hello.txt").exists()
    repo = settings.task_root / payload["task_id"] / "repo"
    assert git(repo, "rev-parse", "HEAD") == commit


def test_analyze_modification_is_policy_violation(worker_context, source_bundle):
    _settings, _app, client = worker_context
    _repo, commit, content, digest = source_bundle
    payload = create_payload(commit, content, digest, mode="analyze", prompt="ANALYZE_MODIFY")
    assert upload(client, payload, content).status_code == 200
    client.post(f"/tasks/{payload['task_id']}/start", json={}, headers=headers())
    assert wait_status(client, payload["task_id"], {"policy_violation"})["status"] == "policy_violation"


def test_worker_cancel_and_timeout(worker_context, source_bundle):
    _settings, _app, client = worker_context
    _repo, commit, content, digest = source_bundle
    cancel_payload = create_payload(commit, content, digest, prompt="SLEEP")
    assert upload(client, cancel_payload, content).status_code == 200
    client.post(f"/tasks/{cancel_payload['task_id']}/start", json={}, headers=headers())
    wait_status(client, cancel_payload["task_id"], {"running"})
    assert (
        client.post(f"/tasks/{cancel_payload['task_id']}/cancel", json={}, headers=headers()).json()[
            "cancelled"
        ]
        is True
    )
    assert wait_status(client, cancel_payload["task_id"], {"cancelled"})["status"] == "cancelled"

    timeout_payload = create_payload(commit, content, digest, prompt="SLEEP")
    assert upload(client, timeout_payload, content).status_code == 200
    client.post(f"/tasks/{timeout_payload['task_id']}/start", json={}, headers=headers())
    assert wait_status(client, timeout_payload["task_id"], {"timed_out"})["status"] == "timed_out"


def test_worker_recovery_marks_running_task_interrupted(worker_context):
    settings, _app, _client = worker_context
    storage = WorkerStorage(settings)
    task_id = str(uuid.uuid4())
    storage.create(
        WorkerTaskRecord(
            task_id=task_id,
            prompt="test",
            mode="workspace",
            environment_template="default",
            timeout_seconds=60,
            source_commit="0" * 40,
            bundle_sha256="0" * 64,
            bundle_size=1,
            status="running",
            created_at=int(time.time()),
        )
    )
    storage.initialize()
    assert storage.load(task_id).status == "interrupted"


def test_worker_events_are_sequential_and_redacted(worker_context):
    settings, _app, _client = worker_context
    storage = WorkerStorage(settings)
    task_id = str(uuid.uuid4())
    storage.create(
        WorkerTaskRecord(
            task_id=task_id,
            prompt="test",
            mode="workspace",
            environment_template="default",
            timeout_seconds=60,
            source_commit="0" * 40,
            bundle_sha256="0" * 64,
            bundle_size=1,
            created_at=int(time.time()),
        )
    )
    first = storage.add_event(task_id, "test", {"value": "sk-test-secret-value"})
    second = storage.add_event(task_id, "test", {"value": "Bearer abcdefg"})
    assert [first.seq, second.seq] == [1, 2]
    raw = (storage.task_dir(task_id) / "events.jsonl").read_text(encoding="utf-8")
    assert "sk-test-secret-value" not in raw
    assert "abcdefg" not in raw


def _completed_initial(client: TestClient, source_bundle, **changes) -> tuple[dict, dict]:
    _source, commit, content, digest = source_bundle
    payload = create_payload(commit, content, digest, **changes)
    assert upload(client, payload, content).status_code == 200
    assert (
        client.post(f"/tasks/{payload['task_id']}/start", json={}, headers=headers()).status_code == 202
    )
    task = wait_status(client, payload["task_id"], {"completed", "policy_violation"})
    return payload, task


def _continue(
    client: TestClient,
    task_id: str,
    number: int,
    prompt: str,
    thread_id: str | None = "worker-test-thread",
) -> tuple[str, dict]:
    run_id = str(uuid.uuid4())
    response = client.post(
        f"/tasks/{task_id}/runs",
        headers=headers(),
        json={
            "run_id": run_id,
            "run_number": number,
            "prompt": prompt,
            "effective_prompt": f"prior context\n{prompt}",
            "timeout_seconds": 60,
            "codex_thread_id": thread_id,
        },
    )
    assert response.status_code == 201, response.text
    assert (
        client.post(f"/tasks/{task_id}/runs/{run_id}/start", headers=headers(), json={}).status_code
        == 202
    )
    return run_id, wait_run(
        client, task_id, run_id, {"completed", "failed", "policy_violation", "timed_out", "cancelled"}
    )


def test_worker_continuation_reuses_repo_and_builds_run_and_cumulative_patches(
    worker_context, source_bundle
):
    settings, _app, client = worker_context
    payload, first = _completed_initial(client, source_bundle)
    repo = settings.task_root / payload["task_id"] / "repo"
    inode = repo.stat().st_ino
    run_id, second = _continue(client, payload["task_id"], 2, "APPEND_FILE")
    assert second["status"] == "completed"
    assert repo.stat().st_ino == inode
    assert (repo / "hello.txt").read_text() == "hello-agent-worker\ncontinued\n"
    result = client.get(f"/tasks/{payload['task_id']}/runs/{run_id}/result", headers=headers()).json()
    assert "continued" in result["run_patch"]
    assert "hello-agent-worker" in result["changes_patch"]
    assert "continued" in result["changes_patch"]
    events = client.get(f"/tasks/{payload['task_id']}/events", headers=headers()).json()["events"]
    assert [event["seq"] for event in events] == list(range(1, len(events) + 1))
    assert [event["run_event_seq"] for event in events if event["run_id"] == run_id] == list(
        range(1, sum(event["run_id"] == run_id for event in events) + 1)
    )


def test_worker_resume_failure_falls_back_to_fresh_exec(worker_context, source_bundle):
    _settings, _app, client = worker_context
    payload, _first = _completed_initial(client, source_bundle)
    run_id, second = _continue(client, payload["task_id"], 2, "FAIL_RESUME APPEND_FILE")
    assert second["status"] == "completed"
    result = client.get(f"/tasks/{payload['task_id']}/runs/{run_id}/result", headers=headers()).json()
    assert result["resume_strategy"] == "fresh_exec_with_context"
    assert result["resume_fallback_reason"]


def test_worker_rejects_cross_task_thread_and_extra_run_fields(worker_context, source_bundle):
    _settings, _app, client = worker_context
    payload, _first = _completed_initial(client, source_bundle)
    invalid = {
        "run_id": str(uuid.uuid4()),
        "run_number": 2,
        "prompt": "continue",
        "effective_prompt": "continue",
        "timeout_seconds": 60,
        "codex_thread_id": "other-task-thread",
        "cwd": "/home/example",
    }
    assert (
        client.post(f"/tasks/{payload['task_id']}/runs", headers=headers(), json=invalid).status_code
        == 422
    )
    invalid.pop("cwd")
    assert (
        client.post(f"/tasks/{payload['task_id']}/runs", headers=headers(), json=invalid).status_code
        == 422
    )


def test_worker_continuation_cannot_change_scheduler_binding(worker_context, source_bundle):
    _settings, _app, client = worker_context
    project_key = "a" * 64
    payload, _first = _completed_initial(
        client,
        source_bundle,
        project_key=project_key,
        resource_class="light",
        execution_strategy="staged",
        max_stages=3,
    )
    base = {
        "run_id": str(uuid.uuid4()),
        "run_number": 2,
        "prompt": "continue",
        "effective_prompt": "continue",
        "timeout_seconds": 60,
        "codex_thread_id": "worker-test-thread",
        "project_key": project_key,
        "resource_class": "light",
        "execution_strategy": "staged",
        "stage_number": 2,
        "max_stages": 3,
    }
    for changed in (
        {"project_key": "b" * 64},
        {"resource_class": "heavy"},
        {"execution_strategy": "single_run"},
        {"max_stages": 2},
    ):
        response = client.post(
            f"/tasks/{payload['task_id']}/runs",
            headers=headers(),
            json={**base, **changed},
        )
        assert response.status_code == 422


def test_worker_allows_manual_runs_after_automatic_stage_limit(worker_context, source_bundle):
    _settings, _app, client = worker_context
    project_key = "c" * 64
    payload, _first = _completed_initial(
        client,
        source_bundle,
        project_key=project_key,
        resource_class="light",
        execution_strategy="staged",
        max_stages=3,
    )
    # Console can contain failed preflight Runs that never reached Worker. The
    # next manual Run remains valid and resumes from the last Worker state.
    number = 4
    run_id = str(uuid.uuid4())
    response = client.post(
        f"/tasks/{payload['task_id']}/runs",
        headers=headers(),
        json={
            "run_id": run_id,
            "run_number": number,
            "prompt": f"manual run {number}",
            "effective_prompt": f"manual run {number}",
            "timeout_seconds": 60,
            "codex_thread_id": "worker-test-thread",
            "project_key": project_key,
            "resource_class": "light",
            "execution_strategy": "staged",
            "stage_number": number,
            "max_stages": 3,
        },
    )
    assert response.status_code == 201, response.text
    assert (
        client.post(
            f"/tasks/{payload['task_id']}/runs/{run_id}/start",
            headers=headers(),
            json={},
        ).status_code
        == 202
    )
    completed = wait_run(
        client,
        payload["task_id"],
        run_id,
        {"completed", "failed", "policy_violation", "timed_out", "cancelled"},
    )
    assert completed["status"] == "completed"
    assert completed["stage_number"] == 4 and completed["max_stages"] == 3


def test_worker_rollback_latest_run_preserves_ignored_files(worker_context, source_bundle):
    settings, _app, client = worker_context
    payload, _first = _completed_initial(client, source_bundle, prompt="CREATE_FILE CREATE_IGNORED")
    repo = settings.task_root / payload["task_id"] / "repo"
    run_id, _second = _continue(client, payload["task_id"], 2, "APPEND_FILE")
    storage = WorkerStorage(settings)
    storage.update_run(payload["task_id"], run_id, codex_thread_id="rolled-back-thread")
    storage.update(payload["task_id"], codex_thread_id="rolled-back-thread")
    response = client.post(
        f"/tasks/{payload['task_id']}/runs/{run_id}/rollback", headers=headers(), json={}
    )
    assert response.status_code == 200, response.text
    assert (repo / "hello.txt").read_text() == "hello-agent-worker\n"
    assert (repo / "cache/runtime.txt").read_text() == "keep ignored\n"
    assert (
        client.get(f"/tasks/{payload['task_id']}/runs/{run_id}", headers=headers()).json()["status"]
        == "rolled_back"
    )
    rolled_back = client.get(f"/tasks/{payload['task_id']}", headers=headers()).json()
    assert rolled_back["codex_thread_id"] is None
    assert rolled_back["rollback_requires_fresh"] is True
    assert rolled_back["current_thread_lineage_id"] == ""


def test_worker_rollback_forces_fresh_lineage_then_allows_resume(worker_context, source_bundle):
    _settings, _app, client = worker_context
    payload, _first = _completed_initial(client, source_bundle)
    run_two, _second = _continue(client, payload["task_id"], 2, "APPEND_FILE")
    assert (
        client.post(
            f"/tasks/{payload['task_id']}/runs/{run_two}/rollback", headers=headers(), json={}
        ).status_code
        == 200
    )
    fresh_lineage = str(uuid.uuid4())
    run_three = str(uuid.uuid4())
    created = client.post(
        f"/tasks/{payload['task_id']}/runs",
        headers=headers(),
        json={
            "run_id": run_three,
            "run_number": 3,
            "prompt": "APPEND_FILE",
            "effective_prompt": "APPEND_FILE",
            "timeout_seconds": 60,
            "resume_strategy": "rollback_fresh_exec",
            "thread_lineage_id": fresh_lineage,
        },
    )
    assert created.status_code == 201, created.text
    client.post(f"/tasks/{payload['task_id']}/runs/{run_three}/start", headers=headers(), json={})
    assert (
        wait_run(client, payload["task_id"], run_three, {"completed"})["resume_strategy"]
        == "rollback_fresh_exec"
    )
    task = client.get(f"/tasks/{payload['task_id']}", headers=headers()).json()
    assert task["rollback_requires_fresh"] is False
    assert task["active_lineage_head_run_id"] == run_three
    run_four = str(uuid.uuid4())
    resumed = client.post(
        f"/tasks/{payload['task_id']}/runs",
        headers=headers(),
        json={
            "run_id": run_four,
            "run_number": 4,
            "prompt": "APPEND_FILE",
            "effective_prompt": "APPEND_FILE",
            "timeout_seconds": 60,
            "codex_thread_id": "worker-test-thread",
            "resume_strategy": "codex_resume",
            "resume_parent_run_id": run_three,
            "thread_lineage_id": fresh_lineage,
        },
    )
    assert resumed.status_code == 201, resumed.text
    client.post(f"/tasks/{payload['task_id']}/runs/{run_four}/start", headers=headers(), json={})
    assert (
        wait_run(client, payload["task_id"], run_four, {"completed"})["resume_strategy"] == "codex_resume"
    )


def test_worker_storage_scan_does_not_follow_symlinks(worker_context, source_bundle, tmp_path):
    settings, _app, client = worker_context
    payload, _task = _completed_initial(client, source_bundle)
    outside = tmp_path / "outside-large.bin"
    outside.write_bytes(b"x" * 2_000_000)
    (settings.task_root / payload["task_id"] / "repo" / "outside-link").symlink_to(outside)
    response = client.get(f"/tasks/{payload['task_id']}/storage", headers=headers())
    assert response.status_code == 200
    value = response.json()
    assert value["symlink_count"] == 1
    assert value["total_bytes"] < outside.stat().st_size
    assert value["complete"] is True


def test_worker_storage_scan_stops_at_file_limit(worker_context, source_bundle):
    settings, _app, client = worker_context
    settings.worker_storage_scan_max_files = 100
    payload, _task = _completed_initial(client, source_bundle)
    cache = settings.task_root / payload["task_id"] / "repo" / "node_modules"
    cache.mkdir()
    for index in range(120):
        (cache / f"file-{index}").write_text("x")
    value = client.get(f"/tasks/{payload['task_id']}/storage", headers=headers()).json()
    assert value["partial"] is True and value["partial_reason"] == "file_limit"
    assert value["has_node_modules"] is True


def test_worker_archive_requires_hash_and_token_then_is_idempotent(worker_context, source_bundle):
    settings, _app, client = worker_context
    payload, _task = _completed_initial(client, source_bundle)
    task_id = payload["task_id"]
    result = client.get(f"/tasks/{task_id}/result", headers=headers()).json()
    digest = hashlib.sha256(result["changes_patch"].encode()).hexdigest()
    assert (
        client.post(
            f"/tasks/{task_id}/archive/prepare",
            headers=headers(),
            json={"cumulative_patch_sha256": "0" * 64},
        ).status_code
        == 409
    )
    prepared = client.post(
        f"/tasks/{task_id}/archive/prepare", headers=headers(), json={"cumulative_patch_sha256": digest}
    )
    assert prepared.status_code == 200, prepared.text
    value = prepared.json()
    assert (
        client.get(f"/tasks/{task_id}/artifacts/cumulative", headers=headers()).content
        == result["changes_patch"].encode()
    )
    rejected = client.post(
        f"/tasks/{task_id}/archive",
        headers=headers(),
        json={
            "confirmation_token": "x" * 40,
            "manifest_sha256": "1" * 64,
            "cumulative_patch_sha256": digest,
        },
    )
    assert rejected.status_code == 409
    assert (settings.task_root / task_id).is_dir()
    archived = client.post(
        f"/tasks/{task_id}/archive",
        headers=headers(),
        json={
            "confirmation_token": value["confirmation_token"],
            "manifest_sha256": "1" * 64,
            "cumulative_patch_sha256": digest,
        },
    )
    assert archived.status_code == 200, archived.text
    assert not (settings.task_root / task_id).exists()
    repeated = client.post(
        f"/tasks/{task_id}/archive",
        headers=headers(),
        json={
            "confirmation_token": value["confirmation_token"],
            "manifest_sha256": "1" * 64,
            "cumulative_patch_sha256": digest,
        },
    )
    assert repeated.status_code == 200 and repeated.json()["idempotent"] is True


def test_worker_archive_rejects_patch_changed_after_prepare(worker_context, source_bundle):
    settings, _app, client = worker_context
    payload, _task = _completed_initial(client, source_bundle)
    task_id = payload["task_id"]
    result = client.get(f"/tasks/{task_id}/result", headers=headers()).json()
    digest = hashlib.sha256(result["changes_patch"].encode()).hexdigest()
    prepared = client.post(
        f"/tasks/{task_id}/archive/prepare", headers=headers(), json={"cumulative_patch_sha256": digest}
    ).json()
    (settings.task_root / task_id / "changes.patch").write_text("changed after prepare")
    response = client.post(
        f"/tasks/{task_id}/archive",
        headers=headers(),
        json={
            "confirmation_token": prepared["confirmation_token"],
            "manifest_sha256": "1" * 64,
            "cumulative_patch_sha256": digest,
        },
    )
    assert response.status_code == 409
    assert (settings.task_root / task_id).is_dir()


def test_worker_only_latest_run_can_rollback_and_active_run_cannot_rollback(
    worker_context, source_bundle
):
    _settings, _app, client = worker_context
    payload, task = _completed_initial(client, source_bundle)
    first_run = task["current_run_id"]
    run_id = str(uuid.uuid4())
    create = client.post(
        f"/tasks/{payload['task_id']}/runs",
        headers=headers(),
        json={
            "run_id": run_id,
            "run_number": 2,
            "prompt": "SLEEP",
            "effective_prompt": "SLEEP",
            "timeout_seconds": 60,
            "codex_thread_id": "worker-test-thread",
        },
    )
    assert create.status_code == 201
    assert (
        client.post(
            f"/tasks/{payload['task_id']}/runs/{first_run}/rollback", headers=headers(), json={}
        ).status_code
        == 409
    )
    client.post(f"/tasks/{payload['task_id']}/runs/{run_id}/start", headers=headers(), json={})
    wait_run(client, payload["task_id"], run_id, {"running"})
    assert (
        client.post(
            f"/tasks/{payload['task_id']}/runs/{run_id}/rollback", headers=headers(), json={}
        ).status_code
        == 409
    )
    client.post(f"/tasks/{payload['task_id']}/runs/{run_id}/cancel", headers=headers(), json={})
    wait_run(client, payload["task_id"], run_id, {"cancelled"})

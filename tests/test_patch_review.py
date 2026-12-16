import hashlib
import subprocess
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from checkpoint_harness.config import WorkerSettings
from checkpoint_harness.main import create_worker_app

TOKEN = "patch-worker-test-token-that-is-long-enough"


def git(repo: Path, *args: str, check: bool = True) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={
            "PATH": "/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "GIT_CONFIG_GLOBAL": "/dev/null",
            "GIT_CONFIG_NOSYSTEM": "1",
        },
    )
    if check and result.returncode:
        raise AssertionError(result.stderr)
    return result.stdout.strip()


@pytest.fixture
def review_worker(tmp_path: Path):
    env = tmp_path / "env.d"
    env.mkdir()
    for name in ("default",):
        (env / f"{name}.env").write_text("")
    codex = tmp_path / "codex"
    codex.write_text("#!/bin/sh\nexit 0\n")
    codex.chmod(0o755)
    settings = WorkerSettings(
        worker_shared_secret=TOKEN,
        worker_data_dir=str(tmp_path / "data"),
        worker_codex_executable=str(codex),
        worker_environment_dir=str(env),
    )
    with TestClient(create_worker_app(settings), client=("127.0.0.1", 45000)) as client:
        yield settings, client


def _review_inputs(tmp_path: Path):
    repo = tmp_path / "source"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    (repo / "README.md").write_text("base\n")
    (repo / "slow.py").write_text("import time\ntime.sleep(5)\n")
    git(repo, "add", "README.md", "slow.py")
    git(repo, "-c", "user.name=T", "-c", "user.email=t@x", "commit", "-qm", "base")
    commit = git(repo, "rev-parse", "HEAD")
    bundle = tmp_path / "source.bundle"
    git(repo, "bundle", "create", str(bundle), "HEAD")
    (repo / "README.md").write_text("base\nreviewed\n")
    patch = (git(repo, "diff") + "\n").encode()
    (repo / "README.md").write_text("base\n")
    return commit, bundle.read_bytes(), patch


def _worker_headers(content_type: str = "application/json"):
    return {"Authorization": f"Bearer {TOKEN}", "Content-Type": content_type}


def _create_worker_review(client: TestClient, tmp_path: Path):
    commit, bundle, patch = _review_inputs(tmp_path)
    review_id, task_id = str(uuid.uuid4()), str(uuid.uuid4())
    payload = {
        "review_id": review_id,
        "task_id": task_id,
        "source_commit": commit,
        "bundle_sha256": hashlib.sha256(bundle).hexdigest(),
        "bundle_size": len(bundle),
        "patch_sha256": hashlib.sha256(patch).hexdigest(),
        "patch_size": len(patch),
        "environment_template": "default",
    }
    assert client.post("/reviews", json=payload, headers=_worker_headers()).status_code == 201
    for endpoint, content in (("bundle", bundle), ("patch", patch)):
        response = client.post(
            f"/reviews/{review_id}/{endpoint}",
            content=content,
            headers={
                **_worker_headers("application/octet-stream"),
                "X-Content-SHA256": hashlib.sha256(content).hexdigest(),
            },
        )
        assert response.status_code == 200, response.text
    return review_id, payload


def test_worker_review_auth_clone_apply_tree_and_validation_only(review_worker, tmp_path):
    _settings, client = review_worker
    assert client.post("/reviews", json={}).status_code == 401
    review_id, _payload = _create_worker_review(client, tmp_path)
    validated = client.post(f"/reviews/{review_id}/validate", json={}, headers=_worker_headers())
    assert validated.status_code == 200, validated.text
    tree = validated.json()["tree_hash"]
    assert len(tree) == 40
    tested = client.post(
        f"/reviews/{review_id}/test",
        headers=_worker_headers(),
        json={
            "profile": "validation-only",
            "timeout_seconds": 30,
            "commands": [],
            "validation_only": True,
        },
    )
    assert tested.status_code == 200 and tested.json()["test_status"] == "passed"
    assert tested.json()["tree_hash"] == tree
    assert client.get(f"/reviews/{review_id}/events", headers=_worker_headers()).json()["events"]


def test_worker_review_rejects_hash_arbitrary_fields_and_executable(review_worker, tmp_path):
    _settings, client = review_worker
    commit, bundle, patch = _review_inputs(tmp_path)
    payload = {
        "review_id": str(uuid.uuid4()),
        "task_id": str(uuid.uuid4()),
        "source_commit": commit,
        "bundle_sha256": hashlib.sha256(bundle).hexdigest(),
        "bundle_size": len(bundle),
        "patch_sha256": hashlib.sha256(patch).hexdigest(),
        "patch_size": len(patch),
        "environment_template": "default",
        "cwd": "/home/example",
        "executable": "bash",
    }
    assert client.post("/reviews", json=payload, headers=_worker_headers()).status_code == 422
    payload.pop("cwd")
    payload.pop("executable")
    assert client.post("/reviews", json=payload, headers=_worker_headers()).status_code == 201
    bad = client.post(
        f"/reviews/{payload['review_id']}/bundle",
        content=bundle,
        headers={**_worker_headers("application/octet-stream"), "X-Content-SHA256": "0" * 64},
    )
    assert bad.status_code == 422


def test_worker_review_test_success_failure_timeout_and_cleanup(review_worker, tmp_path):
    _settings, client = review_worker
    review_id, _payload = _create_worker_review(client, tmp_path)
    assert (
        client.post(f"/reviews/{review_id}/validate", json={}, headers=_worker_headers()).status_code
        == 200
    )
    success = client.post(
        f"/reviews/{review_id}/test",
        headers=_worker_headers(),
        json={
            "profile": "quick",
            "timeout_seconds": 20,
            "commands": [{"arguments": ["python3", "--version"]}],
            "validation_only": False,
        },
    )
    assert success.status_code == 200 and success.json()["test_status"] == "passed"
    denied = client.post(
        f"/reviews/{review_id}/test",
        headers=_worker_headers(),
        json={
            "profile": "bad",
            "timeout_seconds": 20,
            "commands": [{"arguments": ["sudo", "true"]}],
            "validation_only": False,
        },
    )
    assert denied.status_code == 409
    timeout = client.post(
        f"/reviews/{review_id}/test",
        headers=_worker_headers(),
        json={
            "profile": "slow",
            "timeout_seconds": 1,
            "commands": [{"arguments": ["python3", "slow.py"]}],
            "validation_only": False,
        },
    )
    assert timeout.status_code == 200 and timeout.json()["test_status"] == "timed_out"
    assert (
        client.post(f"/reviews/{review_id}/cleanup", json={}, headers=_worker_headers()).status_code
        == 200
    )


def test_worker_review_path_traversal_and_loopback(review_worker, tmp_path):
    settings, client = review_worker
    assert client.get("/reviews/../../etc/passwd", headers=_worker_headers()).status_code in {404, 422}
    external_app = create_worker_app(settings)
    with TestClient(external_app, client=("203.0.113.4", 45001)) as external:
        assert external.get("/health", headers=_worker_headers()).status_code == 403

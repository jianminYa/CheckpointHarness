"""Test the public demonstration and the final approval boundary with real Git."""

import json

import pytest

from checkpoint_harness.cli import example, execute
from checkpoint_harness.config import ClientSettings
from checkpoint_harness.delivery import GitProjectService, GitReviewError


@pytest.mark.parametrize("answer", ["y", "n"])
def test_recovery_demo(tmp_path, monkeypatch, answer):
    monkeypatch.setattr("builtins.input", lambda _: answer)
    trace = tmp_path / "trace.jsonl"
    events = execute(tmp_path, approve=True, trace=trace)
    assert [json.loads(line) for line in trace.read_text().splitlines()] == events
    (restored,) = [e for e in events if e["event"] == "worker.checkpoint_restored"]
    first, last = [e for e in events if e["event"] == "worker.finished"]
    assert restored["tree"] == first["tree"]
    assert last["tree"] == events[-3]["tree"]
    assert events[-2]["test_executions"] == 1
    if answer == "y":
        assert events[-1] == dict(event="delivery.accepted", tree=last["tree"])
    else:
        assert events[-1] == dict(event="delivery.pending", source_unchanged=True)


@pytest.mark.parametrize(
    "fault", ["source", "tree", "patch", "attempt", "approval", "unknown", "commands", "branch"]
)
def test_reject_changed_delivery(tmp_path, fault):
    git = GitProjectService(
        ClientSettings(str(tmp_path), str(tmp_path / "reviews"), str(tmp_path / "locks"))
    )
    project, _ = example(tmp_path, git)
    snapshot = git.inspect_source(str(project))
    (project / "price.py").write_text("def total(n):\n    return n * 3\n")
    patch = tmp_path / "fix.patch"
    patch.write_text(git.run(project, "diff"))
    git.run(project, "add", "price.py")
    tree = git.run(project, "write-tree").strip()
    git.run(project, "restore", "--staged", "--worktree", "price.py")
    request = dict(
        attempt_id="a" * 32,
        profile="quick",
        commands=[{"arguments": ["python3", "verify.py"]}],
        validation_only=False,
    )
    review = dict(
        scheduler_request=request.copy(),
        test_attempt=request["attempt_id"],
        test_profile="quick",
        status="tests_passed",
        test_status="passed",
        test_exit_code=0,
        source_commit=snapshot["head"],
        patch_sha256=git.file_sha256(patch),
        tree_hash=tree,
    )
    if fault == "source":
        git.run(
            project,
            "-c",
            "user.name=Test",
            "-c",
            "user.email=a@example.invalid",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "advance",
        )
    elif fault == "branch":
        git.run(project, "switch", "-c", "new-branch")
    elif fault == "tree":
        review["tree_hash"] = "0" * 40
    elif fault == "patch":
        patch.write_text(patch.read_text() + "\n")
    elif fault == "attempt":
        review["test_attempt"] = "b" * 32
    elif fault == "unknown":
        review["test_status"] = "unknown"
    elif fault == "commands":
        request["commands"] = [{"arguments": ["python3", "--version"]}]
    before = git.inspect_source(str(project))
    with pytest.raises(GitReviewError):
        git.accept(snapshot, patch, review, request, approved=fault != "approval")
    assert git.inspect_source(str(project)) == before
    assert "checkpoint-review/" not in git.run(project, "branch")


@pytest.mark.parametrize("mode", ["pass", "fail", "overwrite", "changed"])
def test_export_local_patch(tmp_path, monkeypatch, mode):
    git = GitProjectService(
        ClientSettings(str(tmp_path), str(tmp_path / "trees"), str(tmp_path / "locks"))
    )
    repo, _ = example(tmp_path, git)
    monkeypatch.setenv("PATH", str(tmp_path) + ":/usr/bin:/bin")
    snapshot = git.inspect_source(str(repo))
    dest = tmp_path / "out.patch"
    driver = tmp_path / "driver"
    driver.mkdir()
    if mode == "overwrite":
        dest.write_text("keep")
    options = dict(
        repo=repo,
        prompts=["price is three", "negative quantities"][: 1 if mode == "fail" else 2],
        verify="price.py" if mode == "changed" else "verify.py",
        output=dest,
    )
    if mode == "pass":
        execute(driver, **options)
        assert "max(0, n)" in dest.read_text()
    elif mode == "overwrite":
        with pytest.raises(FileExistsError):
            execute(driver, **options)
        assert dest.read_text() == "keep"
    else:
        with pytest.raises(RuntimeError, match="verification"):
            execute(driver, **options)
        assert not dest.exists()
    assert git.inspect_source(str(repo)) == snapshot


def test_zero_exit_without_edits_is_not_a_delivery(tmp_path, monkeypatch, capsys):
    git = GitProjectService(
        ClientSettings(str(tmp_path), str(tmp_path / "trees"), str(tmp_path / "locks"))
    )
    repo, stub = example(tmp_path, git)
    stub.write_text("#!/bin/sh\ncat >/dev/null\nexit 0\n")
    monkeypatch.setenv("PATH", str(tmp_path) + ":/usr/bin:/bin")
    driver = tmp_path / "driver"
    driver.mkdir()
    patch = tmp_path / "result.patch"
    with pytest.raises(RuntimeError, match="no changes"):
        execute(driver, repo=repo, prompts=["change price.py"], output=patch)
    assert "patch.empty" in capsys.readouterr().out
    assert not patch.exists()

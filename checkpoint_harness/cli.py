"""Offline recovery demo and a patch-only interface to a local Codex CLI."""

import argparse
import json
import secrets
import shutil
import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from .config import ClientSettings, WorkerSettings
from .delivery import GitProjectService
from .main import create_worker_app
from .session import Session

FIXTURE = r"""#!/usr/bin/env python3
import json,sys
from pathlib import Path
text=sys.stdin.read()
path=Path("price.py")
if "resume" in sys.argv:
    path.write_text("PARTIAL EDIT")
    Path("residue.txt").write_text("left by the failed session")
    sys.exit(2)
if "negative" in text:
    if path.read_text() != "def total(n):\n    return n * 3\n" or Path("residue.txt").exists():
        sys.exit(3)
    if "three" not in text:
        sys.exit(4)
    path.write_text("def total(n):\n    return max(0, n) * 3\n")
else:
    path.write_text("def total(n):\n    return n * 3\n")
print(json.dumps({"type":"thread.started","thread_id":"offline-thread"}))
print(json.dumps({"type":"item.completed","item":{"type":"agent_message","text":"Updated price.py"}}))
print(json.dumps({"type":"turn.completed"}))
"""


def example(root, git):
    source = root / "example"
    source.mkdir()
    git.run(source, "init", "-q", "-b", "main")
    (source / "price.py").write_text("def total(n):\n    return n\n")
    (source / "verify.py").write_text(
        "from price import total\nassert total(4) == 12\nassert total(-1) == 0\nassert total(0) == 0\n"
    )
    git.run(source, "add", "price.py", "verify.py")
    git.run(source, "-c", "user.name=Demo", "-c", "user.email=demo@localhost", "commit", "-qm", "Base")
    stub = root / "codex"
    stub.write_text(FIXTURE)
    stub.chmod(0o700)
    return source, stub


def execute(root, *, repo=None, prompts=None, approve=False, trace=None, output=None, verify=None):
    demo = repo is None
    project_root = root if demo else repo.parent
    git = GitProjectService(ClientSettings(str(project_root), str(root / "review"), str(root / "locks")))
    if not demo and (output.exists() or output.is_symlink()):
        raise FileExistsError(output)
    if demo:
        repo, executable = example(root, git)
        prompts = ["Set the unit price to three.", "Clamp negative quantities to zero."]
    else:
        executable = shutil.which("codex")
        if not executable:
            raise RuntimeError("Codex CLI is required for live tasks")
    snapshot = git.inspect_source(str(repo))
    if verify and (
        Path(verify).name != verify
        or not verify.endswith(".py")
        or verify.startswith("-")
        or (repo / verify).is_symlink()
        or not (repo / verify).is_file()
        or git.source_file(str(repo), snapshot["head"], verify) is None
    ):
        raise ValueError("--verify expects a tracked Python file in the repository root")
    bundle = root / "source.bundle"
    git.create_bundle(str(repo), snapshot["head"], bundle)
    env = root / "env"
    env.mkdir()
    (env / "default.env").touch()
    settings = WorkerSettings(
        worker_data_dir=str(root / "data"),
        worker_shared_secret=secrets.token_hex(32),
        worker_environment_dir=str(env),
        worker_codex_executable=str(executable),
        **({"worker_codex_env_allowlist": ""} if demo else {}),
    )
    events = []

    def emit(name, **fields):
        events.append(dict(event=name, **fields))
        print(name, *(f"{k}={v}" for k, v in fields.items()))

    with TestClient(
        create_worker_app(settings),
        client=("127.0.0.1", 41410),
        headers={"Authorization": "Bearer " + settings.worker_shared_secret},
    ) as client:
        session = Session(client, snapshot, bundle)
        for prompt in prompts:
            result = session.run(prompt)
            for event in session.store.events(session.tid):
                if event.run_id != result["run_id"]:
                    continue
                if event.event_type not in {
                    "worker.checkpoint_saved",
                    "worker.running",
                    "worker.resume_failed",
                    "worker.checkpoint_restored",
                    "worker.finished",
                    "context.prepared",
                }:
                    continue
                emit(
                    event.event_type,
                    turn=event.run_number,
                    **{
                        k: v
                        for k, v in event.payload.items()
                        if k
                        in {
                            "resume",
                            "policy",
                            "tree",
                            "model",
                            "harness",
                            "workspace",
                            "outcome",
                            "decision",
                            "chars",
                        }
                    },
                )
        patch = result["changes_patch"].encode()
        if not demo:
            if not patch:
                emit("patch.empty", exported=False)
                raise RuntimeError(
                    "Codex exited normally but returned no changes. Check the task and CLI sandbox support."
                )
            if verify:
                if verify in result["changed_files"]:
                    raise RuntimeError("The agent changed the verification script")
                review, _ = session.review(patch, [["python3", verify]])
                if review["test_status"] != "passed":
                    raise RuntimeError("Independent verification failed")
                emit("review.passed", tree=review["tree_hash"])
            git.require_snapshot(str(repo), snapshot["branch"], snapshot["head"])
            with output.open("xb") as f:
                f.write(patch)
            emit("patch.exported", bytes=len(patch))
            return events
        if result["resume_strategy"] != "fresh_exec_with_context" or result["changed_files"] != [
            "price.py"
        ]:
            raise RuntimeError("Expected a clean recovery of price.py")
        print(patch.decode())
        path = root / "change.patch"
        path.write_bytes(patch)
        review, request = session.review(patch, [["python3", "verify.py"]])
        if review["test_status"] != "passed":
            raise RuntimeError("Independent checks failed")
        emit("review.passed", tree=review["tree_hash"])
        # Simulate loss of the first response. Resend the identical attempt and verify one execution.
        rid = review["review_id"]
        repeat = session.post(f"/reviews/{rid}/test", request)
        starts = sum(e["event_type"] == "review.test_started" for e in session.store.review_events(rid))
        if starts != 1 or repeat["test_status"] != "passed":
            raise RuntimeError("Duplicate execution")
        emit("review.reused", test_executions=starts)
        if approve and input("Apply to temporary demo repository? [y/N] ").strip().lower() == "y":
            git.accept(snapshot, path, review, request, approved=True)
            tree = git.run(repo, "rev-parse", "HEAD^{tree}").strip()
            if tree != review["tree_hash"]:
                raise RuntimeError("Wrong tree delivered")
            emit("delivery.accepted", tree=tree)
        else:
            git.require_snapshot(str(repo), snapshot["branch"], snapshot["head"])
            emit("delivery.pending", source_unchanged=True)
    if trace:
        with trace.open("x") as stream:
            for row in events:
                print(json.dumps(row), file=stream)
    return events


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    demo = actions.add_parser("demo", help="run without model calls or external repositories")
    demo.add_argument("--approve", action="store_true", help="ask for confirmation after tests")
    demo.add_argument("--trace", type=Path, help="write event summary to a new JSONL file")
    run = actions.add_parser("run", help="use the configured Codex CLI on a trusted Git clone (billable)")
    run.add_argument("repo", type=Path)
    run.add_argument("--prompt", dest="prompts", action="append", required=True)
    run.add_argument("--output", type=Path, required=True, help="new patch outside the source repository")
    run.add_argument(
        "--verify", help="run this unchanged Python script in a separate checkout before export"
    )
    from .tasks import add_commands, dispatch

    add_commands(actions)
    args = parser.parse_args()
    if args.action not in {"run", "demo"}:
        try:
            return dispatch(args)
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            parser.exit(1, f"checkpoint-harness: {exc}\n")
    opts = vars(args)
    if opts.pop("action") == "run":
        opts["repo"] = opts["repo"].resolve(strict=True)
        if opts["output"].resolve().is_relative_to(opts["repo"]):
            parser.error("output must be outside the project")
    with tempfile.TemporaryDirectory(prefix="checkpoint-") as tmp:
        execute(Path(tmp).resolve(), **opts)


if __name__ == "__main__":
    main()

"""Durable, single-user task commands. Each edit runs in a detached Worker process."""

import fcntl
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

import httpx
from fastapi.testclient import TestClient

from .config import ClientSettings, WorkerSettings
from .delivery import GitProjectService
from .main import create_worker_app
from .redactor import redact_text
from .session import Session

ACTIVE = {"queued", "running", "verifying", "rolling_back", "accepting"}
DEMO_PROMPTS = ["Set the unit price to three.", "Clamp negative quantities to zero."]


def home():
    base = Path(os.environ.get("CH_HOME", "~/.local/state/checkpoint-harness")).expanduser().resolve()
    root = base / "jobs"
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    return root


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def save(path, data):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(path)


def lookup(prefix):
    matches = [p for p in home().iterdir() if p.name.startswith(prefix) and (p / "job.json").is_file()]
    if len(matches) != 1 or not prefix:
        raise ValueError("Task ID not found or ambiguous. Use list to see IDs.")
    return matches[0]


@contextmanager
def exclusive(path, *, wait=False):
    with path.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        except BlockingIOError as exc:
            raise BlockingIOError("Task is busy") from exc
        # Closing the last inherited descriptor releases the lock, even after a crash.
        yield handle.fileno()


def status(root):
    data = read(root / "job.json")
    if data["status"] in ACTIVE:
        try:
            with exclusive(root / "owner.lock"):
                data = read(root / "job.json")
                if data["status"] in ACTIVE:
                    data["interrupted_action"] = data["status"]
                    data["status"] = "interrupted"
        except BlockingIOError:
            pass
    return data


def change(root, data, phase, **details):
    if phase == "queued":
        data.pop("strategy", None)
    if phase in {"queued", "rolling_back", "verifying"}:
        for key in ("tree", "request", "review"):
            data.pop(key, None)
    data.update(status=phase, updated=int(time.time()), **details)
    save(root / "job.json", data)
    with (root / "history.jsonl").open("a") as f:
        print(
            json.dumps(
                dict(
                    timestamp=data["updated"],
                    timestamp_ns=time.time_ns(),
                    event_type="task." + phase,
                    run_number=data["turn"] + int(phase in {"queued", "running"}),
                    payload={k: details[k] for k in ("tree", "commit", "error") if k in details},
                )
            ),
            file=f,
        )


def project_service(root, repo):
    return GitProjectService(
        ClientSettings(str(repo.parent), str(root / "trees"), str(home().parent / "locks"))
    )


def task_dir(root):
    return root / "worker" / "tasks" / root.name


def patch(root):
    folder = task_dir(root)
    content = (folder / "changes.patch").read_bytes()
    task = read(folder / "metadata.json")
    if (
        task["patch_truncated"]
        or not content
        or sha256(content).hexdigest() != task["cumulative_patch_sha256"]
    ):
        raise ValueError("Missing, truncated or mismatched patch")
    return content


def trace(root):
    paths = [
        root / "history.jsonl",
        task_dir(root) / "events.jsonl",
        *sorted((root / "worker/reviews").glob("*/events.jsonl")),
    ]
    events = []
    for path in paths:
        if not path.exists():
            continue
        for line in path.read_text().splitlines(keepends=True):
            if not line.endswith("\n"):
                continue
            row = json.loads(line)
            kind = row["event_type"]
            if not kind.startswith(("task.", "context.", "worker.", "review.")):
                continue
            payload = {
                k: v
                for k, v in row.get("payload", {}).items()
                if k
                in {
                    "decision",
                    "tree",
                    "checkpoint",
                    "model",
                    "harness",
                    "workspace",
                    "outcome",
                    "resume",
                    "status",
                    "exit_code",
                    "policy",
                    "chars",
                    "commit",
                    "error",
                }
            }
            events.append(
                dict(
                    timestamp=row["timestamp"],
                    timestamp_ns=row.get("timestamp_ns") or row["timestamp"] * 10**9,
                    turn=row.get("run_number"),
                    event=kind,
                    **payload,
                )
            )
    return sorted(events, key=lambda e: e["timestamp_ns"])


def assert_idle(root):
    # A killed owner can leave a model process or a test group alive.
    for path in [task_dir(root) / "metadata.json", *(root / "worker/reviews").glob("*/metadata.json")]:
        if path.exists() and (group := read(path).get("process_group_id")):
            try:
                os.killpg(group, 0)
            except ProcessLookupError:
                continue
            raise RuntimeError("A previous child group still exists. Inspect it before recovery.")


@contextmanager
def session(root, data):
    assert_idle(root)
    settings = WorkerSettings(
        worker_data_dir=str(root / "worker"),
        worker_shared_secret=secrets.token_hex(32),
        worker_environment_dir=str(root / "env"),
        worker_codex_executable=data["executable"],
        **({"worker_codex_env_allowlist": ""} if data["demo"] else {}),
    )
    # Starting a control command must never re-dispatch a previously queued edit or test.
    with TestClient(
        create_worker_app(settings, requeue=False),
        client=("127.0.0.1", 41410),
        headers={"Authorization": "Bearer " + settings.worker_shared_secret},
    ) as client:
        yield Session(client, data["source"], root / "base.bundle", task_id=root.name)


def launch(root, data, prompts, fd):
    if any(not p.strip() or len(p) > 20000 for p in prompts):
        raise ValueError("Each prompt must contain 1–20000 characters")
    change(root, data, "queued", pending=[redact_text(p) for p in prompts], review=None, error="")
    try:
        subprocess.Popen(
            [sys.executable, "-m", "checkpoint_harness.tasks", str(root), str(fd)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            pass_fds=(fd,),
            cwd=root,
        )
    except OSError as exc:
        change(root, data, "failed", error=str(exc))
        raise


def background(root, fd):
    # fd is inherited from the submitting CLI and stays locked across exec.
    if not os.path.samestat(os.fstat(fd), (root / "owner.lock").stat()):
        raise RuntimeError("Lost job lease")
    data = read(root / "job.json")
    key = sha256(data["source"]["path"].encode()).hexdigest()
    try:
        with (
            exclusive(root.parent / ("project-" + key + ".lock"), wait=True),
            session(root, data) as worker,
        ):
            while data["pending"]:
                prompt = data["pending"][0]
                change(root, data, "running", last_prompt=prompt, owner_pid=os.getpid())
                result = worker.run(prompt, timeout=data["timeout"])
                data.update(
                    turn=result["run_number"],
                    pending=data["pending"][1:],
                    files=result["changed_files"],
                    strategy=result["resume_strategy"],
                )
            if not result["changes_patch"]:
                change(root, data, "empty", error="CLI returned no patch. Check the model and sandbox.")
                return
            patch(root)
            change(root, data, "ready")
    except Exception as exc:
        change(root, data, "failed", error=redact_text(str(exc))[-600:])


def submit(args):
    if args.demo:
        if args.repo or args.prompt:
            raise ValueError("--demo takes no repository or prompt")
    elif not args.repo or not args.prompt:
        raise ValueError("Use submit REPO PROMPT or submit --demo")
    if args.prompt is not None and not args.prompt.strip():
        raise ValueError("Prompt cannot be blank")
    root = home() / str(uuid4())
    root.mkdir(mode=0o700)
    try:
        (root / "env").mkdir()
        (root / "env/default.env").touch()
        if args.demo:
            from .cli import example

            repo, exe = example(root, project_service(root, root / "example"))
            prompts = DEMO_PROMPTS
        else:
            repo = args.repo.resolve(strict=True)
            if root.is_relative_to(repo):
                raise ValueError("Set CH_HOME outside the source repository")
            exe = shutil.which("codex")
            if not exe:
                raise ValueError("Codex CLI not found in PATH")
            prompts = [args.prompt]
        git = project_service(root, repo)
        source = git.inspect_source(str(repo))
        git.create_bundle(str(repo), source["head"], root / "base.bundle")
        data = dict(
            id=root.name,
            source=source,
            executable=str(Path(exe).absolute()),
            demo=args.demo,
            timeout=args.timeout,
            turn=0,
            files=[],
            title="Unit pricing and negative quantities"
            if args.demo
            else redact_text(prompts[0]).strip().splitlines()[0][:100],
        )
        with exclusive(root / "owner.lock") as fd:
            launch(root, data, prompts, fd)
    except Exception:
        if not (root / "job.json").exists():
            shutil.rmtree(root)
        raise
    print(root.name)


def rollback(root, data):
    current = read(task_dir(root) / "metadata.json")
    if (
        current["latest_run_number"] == data["turn"]
        and data["status"] in {"running", "failed"}
        and current["status"] == "completed"
    ):
        raise ValueError(
            "No new checkpoint was created. Refusing to roll back the previous successful turn."
        )
    if current["status"] in {"waiting_for_slot", "queued", "created", "bundle_ready"}:
        raise ValueError("This queued turn has no checkpoint. Submit a new task.")
    with session(root, data) as worker:
        task = worker.store.load(root.name)
        run = worker.store.current_run(root.name)
        change(root, data, "rolling_back", review=None)
        result = worker.post(f"{worker.task_path}/runs/{task.current_run_id}/rollback", {})
        change(
            root,
            data,
            "rolled_back",
            turn=run.run_number,
            last_prompt=run.prompt,
            files=result["changed_files"],
            pending=[],
            error="",
        )


def verify(root, data, script):
    raw = patch(root)
    script = script or data.get("script") or ("verify.py" if data["demo"] else None)
    if (
        not script
        or not script.isascii()
        or Path(script).name != script
        or script.startswith("-")
        or not script.endswith(".py")
    ):
        raise ValueError("Specify a tracked Python script at the project root")
    source = data["source"]
    repo = Path(source["path"])
    git = project_service(root, repo)
    git.require_snapshot(str(repo), source["branch"], source["head"])
    if (
        script in data["files"]
        or (repo / script).is_symlink()
        or git.source_file(str(repo), source["head"], script) is None
    ):
        raise ValueError("Verification requires an unchanged tracked script")

    def bind(rid, request):
        change(root, data, "verifying", review=rid, request=request, script=script, error="")

    with session(root, data) as worker:
        review, _ = worker.review(raw, [["python3", script]], before_test=bind)
        finish_review(root, data, review)


def finish_review(root, data, review):
    if (
        review.get("test_status") == "passed"
        and review.get("test_attempt") == data["request"]["attempt_id"]
    ):
        change(root, data, "verified", tree=review["tree_hash"], error="")
    elif review.get("test_status") == "failed":
        change(
            root,
            data,
            "test_failed",
            error=redact_text(review.get("test_summary") or "Test failed")[-500:],
        )
    else:
        change(root, data, "unknown", error="No conclusive receipt. Inspect the review before retrying.")


def accept(root, data):
    raw = patch(root)
    source = data["source"]
    review_dir = root / "worker" / "reviews" / data["review"]
    review = read(review_dir / "metadata.json")
    receipt = read(review_dir / "test-receipt.json")
    if (
        receipt.get("exit_code") != 0
        or data["tree"] != review["tree_hash"]
        or review["task_id"] != root.name
        or any(
            receipt.get(k) != review[k]
            for k in (
                "review_id",
                "test_attempt",
                "test_profile",
                "tree_hash",
                "patch_sha256",
                "scheduler_request",
            )
        )
    ):
        raise ValueError("Receipt does not match the verified change")
    git = project_service(root, Path(source["path"]))
    git.require_snapshot(source["path"], source["branch"], source["head"])
    print(raw.decode(errors="replace"))
    if input(f"Apply to {source['path']} ({source['branch']})? Type yes: ").strip() != "yes":
        print("Declined. No changes applied.")
        return
    change(root, data, "accepting")
    commit = git.accept(source, task_dir(root) / "changes.patch", review, data["request"], approved=True)
    change(root, data, "accepted", commit=commit)


def summary(data):
    keys = (
        "id",
        "status",
        "turn",
        "updated",
        "title",
        "files",
        "strategy",
        "script",
        "review",
        "tree",
        "commit",
        "error",
        "interrupted_action",
    )
    return {k: data[k] for k in keys if data.get(k) not in ("", None)}


def row(data):
    return f"{data['id'][:8]}  {data['status']:<14}  {data['turn']:>3}  {data['title']}"


def jobs():
    roots = (f.parent for f in home().glob("*/job.json"))
    return sorted((status(r) for r in roots), key=lambda d: d["updated"], reverse=True)


def add_commands(actions):
    sub = actions.add_parser("submit", help="queue a coding task and print its ID")
    sub.add_argument("repo", nargs="?", type=Path)
    sub.add_argument("prompt", nargs="?")
    sub.add_argument("--timeout", type=int, default=600, help="seconds per turn (60–3600)")
    sub.add_argument("--demo", action="store_true", help="create an offline two-turn example")
    ls = actions.add_parser("list", help="list persistent tasks")
    ls.add_argument("--json", action="store_true")
    report = actions.add_parser("report", help="write a local, offline HTML review dashboard")
    report.add_argument("--output", type=Path, required=True)
    for cmd, help_text in {
        "status": "show one task",
        "wait": "wait for a task to stop running",
        "trace": "show recovery and review decisions",
        "answer": "show the latest model summary",
        "diff": "print cumulative patch",
        "resume": "queue another turn",
        "rollback": "undo only the latest turn",
        "verify": "run an unchanged Python script in a separate checkout",
        "reconcile": "look up an interrupted verification without running tests",
        "accept": "review the patch and confirm a local fast-forward",
    }.items():
        sub = actions.add_parser(cmd, help=help_text)
        sub.add_argument("id")
        if cmd == "resume":
            sub.add_argument("prompt", nargs="?", help="defaults to the reverted request after rollback")
        if cmd == "wait":
            sub.add_argument("--timeout", type=float, default=1300)
        if cmd == "verify":
            sub.add_argument("script", nargs="?")
            sub.add_argument(
                "--retry",
                action="store_true",
                help="explicitly run a new attempt after an unknown result",
            )


def mutate(root, args):
    with exclusive(root / "owner.lock") as fd:
        data = read(root / "job.json")
        state = data["status"]
        action = args.action
        if state == "accepted" or state == "accepting":
            raise ValueError("Already delivered or delivery uncertain. Inspect the source branch.")
        if (
            state in {"verifying", "unknown"}
            and action != "reconcile"
            and not (state == "unknown" and action == "verify" and args.retry)
        ):
            raise ValueError(
                "Use reconcile to check the last attempt, or verify --retry after an unknown result"
            )
        if state == "queued" and action == "resume":
            assert_idle(root)
            launch(root, data, [args.prompt] if args.prompt else data["pending"], fd)
        elif action == "resume" and state in {"ready", "verified", "empty", "rolled_back", "test_failed"}:
            prompt = args.prompt or (data["last_prompt"] if state == "rolled_back" else "")
            assert_idle(root)
            launch(root, data, [prompt], fd)
        elif action == "rollback" and state not in {"rolled_back", "queued"}:
            if not (task_dir(root) / "metadata.json").exists():
                raise ValueError("No saved turn. Submit a new task.")
            rollback(root, data)
        elif action == "verify" and state in {"ready", "test_failed", "unknown"}:
            verify(root, data, args.script)
        elif action == "reconcile" and data.get("review") and state in {"verifying", "unknown"}:
            with session(root, data) as worker:
                finish_review(root, data, worker.store.load_review(data["review"]))
        elif action == "accept" and state == "verified":
            accept(root, data)
        else:
            raise ValueError(f"Cannot {action} a {state} task. Check status and trace.")
        print(row(data))
        if data["status"] in {"test_failed", "unknown"}:
            raise RuntimeError(data["error"])


def dispatch(args):
    os.umask(0o077)
    if args.action == "submit":
        if not 60 <= args.timeout <= 3600:
            raise ValueError("Timeout must be 60–3600 seconds")
        return submit(args)
    if args.action == "list":
        items = jobs()
        print(
            json.dumps([summary(d) for d in items], ensure_ascii=False)
            if args.json
            else "\n".join(["ID          STATE           TURN  TASK", *map(row, items)])
        )
        return
    if args.action == "report":
        from .dashboard import render

        render(args.output)
        print(args.output.resolve())
        return
    root = lookup(args.id)
    if args.action in {"wait", "status"}:
        data = status(root)
        if args.action == "wait":
            deadline = time.monotonic() + args.timeout
            while True:
                if data["status"] not in ACTIVE:
                    try:
                        with exclusive(root / "owner.lock"):
                            if read(root / "job.json")["status"] == data.get(
                                "interrupted_action", data["status"]
                            ):
                                break
                    except BlockingIOError:
                        pass
                if time.monotonic() >= deadline:
                    raise TimeoutError("Wait expired. The task was not cancelled.")
                time.sleep(0.1)
                data = status(root)
        print(json.dumps(summary(data), ensure_ascii=False, indent=2))
        if args.action == "wait" and data["status"] in {
            "interrupted",
            "failed",
            "unknown",
            "empty",
            "test_failed",
        }:
            raise RuntimeError(data.get("error") or data["status"])
        return
    if args.action == "answer":
        if status(root)["status"] not in {
            "ready",
            "empty",
            "verified",
            "accepted",
            "test_failed",
            "unknown",
        }:
            raise ValueError("No current answer. Check status first.")
        print(redact_text(read(task_dir(root) / "metadata.json").get("final_response", "")))
        return
    if args.action == "trace":
        for event in trace(root):
            print(json.dumps(event, ensure_ascii=False))
        return
    if args.action == "diff":
        if status(root)["status"] in ACTIVE:
            raise ValueError("Wait for the current operation")
        sys.stdout.buffer.write(patch(root))
        return
    try:
        mutate(root, args)
    except (httpx.HTTPError, KeyError, EOFError) as exc:
        raise RuntimeError(f"Operation stopped. Check status and trace. {exc}") from exc


if __name__ == "__main__":
    background(Path(sys.argv[1]), int(sys.argv[2]))

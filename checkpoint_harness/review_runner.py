import asyncio
import hashlib
import json
import os
import shutil
import signal
import time
import uuid
from pathlib import Path

from checkpoint_harness.config import WorkerSettings
from checkpoint_harness.models import WorkerReviewTestRequest
from checkpoint_harness.scheduler import SchedulerLease, WeightedScheduler
from checkpoint_harness.security import redact_text, safe_json_dump
from checkpoint_harness.storage import WorkerStorage

ALLOWED_EXECUTABLES = {
    "python",
    "python3",
    "pytest",
    "uv",
    "ruff",
    "mypy",
    "node",
    "npm",
    "pnpm",
    "yarn",
    "bun",
    "cargo",
    "go",
    "make",
    "cmake",
    "ctest",
}


class ReviewRunner:
    def __init__(
        self, settings: WorkerSettings, storage: WorkerStorage, scheduler: WeightedScheduler
    ) -> None:
        self.settings = settings
        self.storage = storage
        self.scheduler = scheduler
        self._processes: dict[str, asyncio.subprocess.Process] = {}
        self._jobs: dict[str, asyncio.Task[None]] = {}

    async def shutdown(self) -> None:
        for process in list(self._processes.values()):
            await self._terminate(process)

    async def recover(self, *, requeue: bool = True) -> None:
        for review in self.storage.review_records():
            if (
                review.get("status") == "interrupted"
                and review.get("test_attempt")
                and not review.get("reconciled")
            ):
                await self._reconcile(review)
                continue
            if (
                not requeue
                or review.get("status") != "waiting_for_slot"
                or not isinstance(review.get("scheduler_request"), dict)
            ):
                continue
            review_id = str(review.get("review_id", ""))
            if review_id in self._jobs:
                continue
            request = WorkerReviewTestRequest.model_validate(review["scheduler_request"])
            self._jobs[review_id] = asyncio.create_task(
                self.test(review_id, request), name=f"review-recover-{review_id}"
            )

    async def _reconcile(self, review: dict) -> None:
        """Only consume a Worker receipt for this exact attempt. Never replay a test here."""
        rid = review["review_id"]
        root = self.storage.review_dir(rid)
        receipt = root / "test-receipt.json"
        repo = root / "repo"
        fields = {
            "reconciled": True,
            "test_status": "unknown",
            "test_exit_code": None,
            "error_summary": "测试结果无法核实，请人工检查后重新审核。",
        }
        try:
            if (
                receipt.is_symlink()
                or not receipt.is_file()
                or repo.is_symlink()
                or not (repo / ".git").is_dir()
            ):
                raise ValueError("missing receipt or repository")
            data = json.loads(receipt.read_text())
            keys = (
                "review_id",
                "test_attempt",
                "patch_sha256",
                "tree_hash",
                "test_profile",
                "scheduler_request",
            )
            if not isinstance(data, dict) or any(data.get(k) != review[k] for k in keys):
                raise ValueError("receipt binding changed")
            code = data["exit_code"]
            if type(code) is not int or not isinstance(data["summary"], str):
                raise ValueError("invalid receipt")
            if (await self._git(repo, "status", "--porcelain=v1")).strip():
                raise ValueError("dirty workspace")
            if (await self._git(repo, "rev-parse", "HEAD^{tree}")).strip() != review["tree_hash"]:
                raise ValueError("tree changed")
            fields.update(
                status="tests_passed" if code == 0 else "tests_failed",
                test_status="passed" if code == 0 else "failed",
                test_exit_code=code,
                test_summary=data["summary"],
                error_summary="",
            )
        except (OSError, ValueError, KeyError, RuntimeError, TimeoutError):
            pass  # Ambiguous outcome stays interrupted. No implicit approval or retry.
        self.storage.update_review(rid, **fields)
        self.storage.add_review_event(
            rid,
            "review.reconciled",
            {
                "outcome": fields["test_status"],
                "attempt": review["test_attempt"],
                "decision": "inspect" if fields["test_status"] == "unknown" else "reuse_receipt",
            },
        )

    async def validate(self, review_id: str) -> dict:
        with self.storage.review_operation(review_id):
            review = self.storage.load_review(review_id)
            if review["status"] == "validated":
                return review
            if review["status"] not in {"bundle_ready", "validation_failed"}:
                raise ValueError("review is not ready for validation")
            root = self.storage.review_dir(review_id)
            bundle, patch, repo = root / "source.bundle", root / "patch.diff", root / "repo"
            if hashlib.sha256(bundle.read_bytes()).hexdigest() != review["bundle_sha256"]:
                raise ValueError("bundle digest mismatch")
            if hashlib.sha256(patch.read_bytes()).hexdigest() != review["patch_sha256"]:
                raise ValueError("patch digest mismatch")
            self.storage.update_review(review_id, status="validating", error_summary="")
            self.storage.add_review_event(review_id, "review.validation_started", {})
            try:
                if repo.exists():
                    shutil.rmtree(repo)
                await self._command("git", "clone", "--no-checkout", str(bundle), str(repo), timeout=120)
                await self._git(repo, "checkout", "--detach", review["source_commit"])
                head = (await self._git(repo, "rev-parse", "HEAD")).strip()
                if head != review["source_commit"]:
                    raise RuntimeError("source commit mismatch")
                await self._git(repo, "apply", "--check", "--whitespace=error", str(patch))
                await self._git(repo, "apply", "--index", "--whitespace=error", str(patch))
                await self._git(repo, "diff", "--cached", "--check")
                await self._git(
                    repo,
                    "-c",
                    "user.name=CheckpointHarness Review",
                    "-c",
                    "user.email=agent-review@localhost",
                    "commit",
                    "-m",
                    "CheckpointHarness isolated patch review",
                )
                tree_hash = (await self._git(repo, "rev-parse", "HEAD^{tree}")).strip()
                updated = self.storage.update_review(review_id, status="validated", tree_hash=tree_hash)
                self.storage.add_review_event(
                    review_id, "review.validation_passed", {"tree_hash": tree_hash[:12]}
                )
                return updated
            except Exception as exc:
                safe = redact_text(str(exc))[-2000:]
                self.storage.update_review(review_id, status="validation_failed", error_summary=safe)
                self.storage.add_review_event(review_id, "review.validation_failed", {"error": safe})
                raise

    async def test(self, review_id: str, request: WorkerReviewTestRequest) -> dict:
        review = self.storage.load_review(review_id)
        if review["status"] not in {"validated", "tests_failed", "tests_passed", "waiting_for_slot"}:
            raise ValueError("review is not validated")
        self._validate_commands(request)
        if review_id in self._jobs and self._jobs[review_id] is not asyncio.current_task():
            raise ValueError("test already in progress")
        if not request.attempt_id:
            request = request.model_copy(update={"attempt_id": uuid.uuid4().hex})
        if review.get("test_attempt") == request.attempt_id:
            if review.get("scheduler_request") != request.model_dump():
                raise ValueError("test attempt already bound")
            if review["status"] in {"tests_passed", "tests_failed"}:
                return review
        self.storage.update_review(
            review_id,
            status="waiting_for_slot",
            test_status="queued",
            scheduler_request=request.model_dump(),
            scheduler_weight=self.scheduler.capacity,
            test_attempt=request.attempt_id,
            reconciled=False,
            scheduler_enqueued_at=int(review.get("scheduler_enqueued_at") or time.time()),
        )
        self.storage.add_review_event(
            review_id,
            "review.scheduler_enqueued",
            {
                "resource_class": "patch_review_test",
                "scheduler_weight": self.scheduler.capacity,
            },
        )

        async def execute(_lease: SchedulerLease) -> None:
            await self._test_now(review_id, request)

        async def state(kind: str, payload: dict) -> None:
            if kind == "queued":
                self.storage.update_review(
                    review_id, status="waiting_for_slot", queue_position=payload["queue_position"]
                )
                self.storage.add_review_event(review_id, "review.scheduler_waiting", payload)
            elif kind == "acquired":
                self.storage.update_review(
                    review_id, queue_position=None, slot_acquired_at=payload["acquired_at"]
                )
                self.storage.add_review_event(review_id, "review.scheduler_slot_acquired", payload)
            elif kind == "released":
                self.storage.update_review(review_id, slot_released_at=payload["released_at"])
                self.storage.add_review_event(review_id, "review.scheduler_slot_released", payload)

        job = asyncio.create_task(
            self.scheduler.submit(
                key=f"review:{review_id}",
                resource_class="heavy",
                project_key=str(review.get("project_key", "")),
                project_write=True,
                callback=execute,
                on_state=state,
                enqueued_at=int(review.get("scheduler_enqueued_at") or time.time()),
            )
        )
        self._jobs[review_id] = job
        try:
            await job
            return self.storage.load_review(review_id)
        finally:
            self._jobs.pop(review_id, None)

    async def _test_now(self, review_id: str, request: WorkerReviewTestRequest) -> dict:
        with self.storage.review_operation(review_id):
            review = self.storage.load_review(review_id)
            if review["status"] not in {"waiting_for_slot", "validated", "tests_failed", "tests_passed"}:
                raise ValueError("review is not validated")
            self._validate_commands(request)
            repo = self.storage.review_dir(review_id) / "repo"
            if (
                repo.is_symlink()
                or not (repo / ".git").exists()
                or repo.parent != self.storage.review_dir(review_id)
            ):
                raise RuntimeError("review repository is invalid")
            self.storage.update_review(
                review_id,
                status="testing",
                test_status="running",
                test_profile=request.profile,
                test_exit_code=None,
                test_summary="",
                error_summary="",
            )
            self.storage.add_review_event(review_id, "review.test_started", {"profile": request.profile})
            started = time.monotonic()
            output: list[str] = []
            exit_code = 0
            try:
                for command in request.commands:
                    remaining = max(1, request.timeout_seconds - int(time.monotonic() - started))
                    code, text = await self._run_test_command(
                        review_id, repo, command.arguments, remaining, review["environment_template"]
                    )
                    output.append(f"$ {' '.join(command.arguments)}\n{text}")
                    log_path = self.storage.review_dir(review_id) / "test.log"
                    with log_path.open("a", encoding="utf-8") as handle:
                        handle.write(redact_text(f"$ {' '.join(command.arguments)}\n{text}\n"))
                    log_path.chmod(0o600)
                    self.storage.add_review_event(
                        review_id,
                        "review.test_command",
                        {
                            "executable": Path(command.arguments[0]).name,
                            "exit_code": code,
                            "output": text[-20000:],
                        },
                    )
                    if code != 0:
                        exit_code = code
                        break
                status_value = (await self._git(repo, "status", "--porcelain=v1")).strip()
                if status_value:
                    raise RuntimeError("测试修改了 Review 工作树")
                tree_hash = (await self._git(repo, "rev-parse", "HEAD^{tree}")).strip()
                if tree_hash != review["tree_hash"]:
                    raise RuntimeError("测试后的 Git Tree 与校验结果不一致")
                summary = "\n\n".join(output)[-self.settings.worker_review_output_max_bytes :]
                final_status = "tests_passed" if exit_code == 0 else "tests_failed"
                # Write separately before projecting the result onto mutable review metadata.
                safe_json_dump(
                    self.storage.review_dir(review_id) / "test-receipt.json",
                    {
                        "review_id": review_id,
                        "test_attempt": request.attempt_id,
                        "patch_sha256": review["patch_sha256"],
                        "tree_hash": tree_hash,
                        "test_profile": request.profile,
                        "scheduler_request": request.model_dump(),
                        "exit_code": exit_code,
                        "summary": summary,
                    },
                )
                updated = self.storage.update_review(
                    review_id,
                    status=final_status,
                    test_status="passed" if exit_code == 0 else "failed",
                    test_exit_code=exit_code,
                    test_summary=summary,
                    tree_hash=tree_hash,
                    pid=None,
                    process_group_id=None,
                )
                self.storage.add_review_event(
                    review_id,
                    "review.test_finished",
                    {"status": updated["test_status"], "exit_code": exit_code},
                )
                return updated
            except asyncio.TimeoutError:
                updated = self.storage.update_review(
                    review_id,
                    status="tests_failed",
                    test_status="timed_out",
                    test_exit_code=None,
                    error_summary="测试超时",
                    pid=None,
                    process_group_id=None,
                )
                self.storage.add_review_event(review_id, "review.test_finished", {"status": "timed_out"})
                return updated
            except Exception as exc:
                safe = redact_text(str(exc))[-2000:]
                self.storage.update_review(
                    review_id,
                    status="tests_failed",
                    test_status="failed",
                    error_summary=safe,
                    pid=None,
                    process_group_id=None,
                )
                self.storage.add_review_event(
                    review_id, "review.test_finished", {"status": "failed", "error": safe}
                )
                raise

    async def cancel(self, review_id: str) -> bool:
        process = self._processes.get(review_id)
        if process is None:
            cancelled = await self.scheduler.cancel(f"review:{review_id}")
            if cancelled:
                self.storage.update_review(
                    review_id,
                    status="tests_failed",
                    test_status="cancelled",
                    pid=None,
                    process_group_id=None,
                )
                self.storage.add_review_event(review_id, "review.test_finished", {"status": "cancelled"})
            return cancelled
        await self._terminate(process)
        self.storage.update_review(
            review_id, status="tests_failed", test_status="cancelled", pid=None, process_group_id=None
        )
        self.storage.add_review_event(review_id, "review.test_finished", {"status": "cancelled"})
        return True

    def _validate_commands(self, request: WorkerReviewTestRequest) -> None:
        if request.validation_only and request.commands:
            raise ValueError("validation-only cannot contain commands")
        for command in request.commands:
            executable = Path(command.arguments[0]).name.lower()
            if "/" in command.arguments[0] or executable not in ALLOWED_EXECUTABLES:
                raise ValueError("test executable is not allowed")
            if executable in {"python", "python3", "node"} and any(
                value in {"-c", "-e", "--eval"} for value in command.arguments[1:]
            ):
                raise ValueError("inline evaluation is not allowed")
            if executable in {"npm", "pnpm", "yarn"} and any(
                value in {"exec", "dlx"} for value in command.arguments[1:]
            ):
                raise ValueError("dynamic executable is not allowed")
            if any(self._argument_escapes(value) for value in command.arguments[1:]):
                raise ValueError("test argument escapes review repository")

    @staticmethod
    def _argument_escapes(value: str) -> bool:
        candidates = [value]
        if "=" in value:
            candidates.append(value.split("=", 1)[1])
        return any(
            candidate.startswith(("/", "~")) or ".." in Path(candidate).parts for candidate in candidates
        )

    async def _run_test_command(
        self, review_id: str, repo: Path, arguments: list[str], timeout: int, template: str
    ) -> tuple[int, str]:
        process = await asyncio.create_subprocess_exec(
            *arguments,
            cwd=repo,
            env=self._environment(template),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True,
        )
        self._processes[review_id] = process
        self.storage.update_review(review_id, pid=process.pid, process_group_id=process.pid)
        try:
            stdout, _ = await asyncio.wait_for(process.communicate(), timeout=timeout)
            await self._cleanup_process_group(process.pid)
            return int(process.returncode or 0), redact_text(stdout.decode(errors="replace"))[
                -self.settings.worker_review_output_max_bytes :
            ]
        except asyncio.TimeoutError:
            await self._terminate(process)
            raise
        finally:
            self._processes.pop(review_id, None)

    def _environment(self, template: str) -> dict[str, str]:
        # Never forward the model provider environment to project tests.
        return {
            "HOME": str(self.settings.home_dir),
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "TERM": "dumb",
            "TMPDIR": str(self.settings.tmp_dir),
            "PYTHONDONTWRITEBYTECODE": "1",
        }

    async def _git(self, repo: Path, *arguments: str, timeout: int = 60) -> str:
        return await self._command("git", "-C", str(repo), *arguments, timeout=timeout)

    async def _command(self, *arguments: str, timeout: int) -> str:
        process = await asyncio.create_subprocess_exec(
            *arguments,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
        if process.returncode != 0:
            raise RuntimeError(redact_text(stderr.decode(errors="replace"))[-2000:])
        return stdout.decode(errors="replace")

    @staticmethod
    async def _terminate(process: asyncio.subprocess.Process) -> None:
        if process.returncode is not None:
            return
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(process.wait(), timeout=5)
        except asyncio.TimeoutError:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            await process.wait()

    @staticmethod
    async def _cleanup_process_group(process_group_id: int) -> bool:
        try:
            os.killpg(process_group_id, 0)
        except ProcessLookupError:
            return False
        try:
            os.killpg(process_group_id, signal.SIGTERM)
        except ProcessLookupError:
            return False
        for _ in range(20):
            await asyncio.sleep(0.1)
            try:
                os.killpg(process_group_id, 0)
            except ProcessLookupError:
                return True
        try:
            os.killpg(process_group_id, signal.SIGKILL)
        except ProcessLookupError:
            pass
        return True

import asyncio
import hashlib
import json
import os
import re
import shutil
import signal
import time
from pathlib import Path
from typing import Any

from checkpoint_harness.config import WorkerSettings
from checkpoint_harness.models import TERMINAL_STATUSES, WorkerRunRecord, WorkerTaskRecord
from checkpoint_harness.scheduler import SchedulerLease, WeightedScheduler
from checkpoint_harness.security import redact_text, redact_value
from checkpoint_harness.storage import WorkerStorage


class WorkerRunner:
    def __init__(
        self, settings: WorkerSettings, storage: WorkerStorage, scheduler: WeightedScheduler
    ) -> None:
        self.settings = settings
        self.storage = storage
        self.scheduler = scheduler
        self._jobs: dict[str, asyncio.Task[None]] = {}
        self._processes: dict[str, asyncio.subprocess.Process] = {}
        self._cancelled: set[str] = set()
        self._run_tasks: dict[str, str] = {}

    @property
    def active_run_ids(self) -> set[str]:
        return {run_id for run_id, job in self._jobs.items() if not job.done()} | {
            run_id for run_id, process in self._processes.items() if process.returncode is None
        }

    async def recover(self, *, requeue: bool = True) -> None:
        for task in self.storage.task_records():
            run = self.storage.current_run(task.task_id)
            if run and task.status == "interrupted" and not task.continuation_block_reason:
                # A stopped process can leave arbitrary partial edits. Preserve them for inspection.
                state = "unavailable"
                if run.start_checkpoint:
                    try:
                        repo = self._validate_repo(task.task_id, task)
                        expected = await self._checkpoint_tree(repo, run.start_checkpoint)
                        actual = await self._snapshot_tree(repo, task.task_id, "restart")
                        state = "unchanged" if actual == expected else "diverged"
                    except (OSError, ValueError, RuntimeError, TimeoutError):
                        state = "unverified"
                reason = (
                    "Worker 中断，需先撤销本轮，再用新会话继续。"
                    if state in {"unchanged", "diverged"}
                    else "Worker 中断，无法核实检查点，请人工检查。"
                )
                self.storage.update_run(
                    task.task_id,
                    run.run_id,
                    status="interrupted",
                    error_summary=reason,
                    thread_invalidated_at=int(time.time()),
                    thread_invalidation_reason="restart",
                )
                self.storage.update(
                    task.task_id,
                    codex_thread_id=None,
                    active_lineage_head_run_id=None,
                    current_thread_lineage_id="",
                    rollback_requires_fresh=True,
                    error_summary=reason,
                    continuation_block_reason=reason,
                )
                self.storage.add_event(
                    task.task_id,
                    "worker.recovery_checked",
                    {
                        "model": "invalidated",
                        "harness": "interrupted",
                        "workspace": state,
                        "outcome": "unknown",
                        "decision": "require_rollback"
                        if state in {"unchanged", "diverged"}
                        else "manual_inspection",
                        "checkpoint": run.start_checkpoint,
                    },
                    run.run_id,
                )
            if (
                requeue
                and run
                and run.status in {"queued", "waiting_for_slot"}
                and run.run_id not in self._jobs
            ):
                await self._queue(task, run)

    async def start_task(self, task_id: str) -> WorkerTaskRecord:
        task = self.storage.load(task_id)
        run = self.storage.current_run(task_id)
        if task.status != "bundle_ready" or run is None:
            raise ValueError("task bundle is not ready")
        await self._queue(task, run)
        return self.storage.load(task_id)

    async def start_run(self, task_id: str, run_id: str) -> WorkerRunRecord:
        task = self.storage.load(task_id)
        run = self.storage.load_run(task_id, run_id)
        if run.run_number != task.latest_run_number or task.current_run_id != run_id:
            raise ValueError("run is not current")
        if run.status in {"queued", "waiting_for_slot"} and run_id in self._jobs:
            return run
        if run.status != "created":
            raise ValueError("run is not ready")
        self._validate_repo(task_id, task)
        await self._queue(task, run)
        return self.storage.load_run(task_id, run_id)

    async def _queue(self, task: WorkerTaskRecord, run: WorkerRunRecord) -> None:
        now = int(run.queued_at or time.time())
        weight = self.scheduler.capacity if run.resource_class == "heavy" else 1
        self.storage.update_run(
            task.task_id, run.run_id, status="waiting_for_slot", queued_at=now, scheduler_weight=weight
        )
        self.storage.update(
            task.task_id,
            status="waiting_for_slot",
            current_run_id=run.run_id,
            latest_run_number=run.run_number,
        )
        self.storage.add_event(
            task.task_id,
            "worker.scheduler_enqueued",
            {
                "status": "waiting_for_slot",
                "resource_class": run.resource_class,
                "scheduler_weight": weight,
            },
            run.run_id,
        )
        self._run_tasks[run.run_id] = task.task_id
        self._jobs[run.run_id] = asyncio.create_task(
            self._run_guarded(task.task_id, run.run_id),
            name=f"worker-{task.task_id}-{run.run_number}",
        )

    async def cancel(self, task_id: str, run_id: str | None = None) -> bool:
        task = self.storage.load(task_id)
        selected = run_id or task.current_run_id
        run = self.storage.load_run(task_id, selected)
        if run.status in TERMINAL_STATUSES:
            return False
        self._cancelled.add(selected)
        process = self._processes.get(selected)
        if process and process.returncode is None:
            await self._terminate(process)
            return True
        job = self._jobs.get(selected)
        if job and not job.done() and run.status in {"queued", "waiting_for_slot"}:
            await self.scheduler.cancel(f"run:{selected}")
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)
            self._finish_cancelled(task_id, selected)
            return True
        return bool(job and not job.done())

    async def rollback(self, task_id: str, run_id: str) -> dict[str, Any]:
        task = self.storage.load(task_id)
        run = self.storage.load_run(task_id, run_id)
        if any(not job.done() and self._run_tasks.get(key) == task_id for key, job in self._jobs.items()):
            raise ValueError("a task run is active")
        if run.run_number != task.latest_run_number or task.current_run_id != run_id:
            raise ValueError("only the latest run can be rolled back")
        if run.status == task.status == "rolled_back":
            patch = (self.storage.task_dir(task_id) / "changes.patch").read_text(encoding="utf-8")
            if self._digest(patch) != task.cumulative_patch_sha256:
                raise ValueError("rollback result unavailable")
            return self._result_value(task, run, patch)
        if run.status not in TERMINAL_STATUSES or run.status == "rolled_back":
            raise ValueError("run cannot be rolled back")
        if not run.start_checkpoint:
            raise ValueError("run checkpoint is unavailable")
        repo = self._validate_repo(task_id, task)
        await self._checked_restore(repo, task_id, run_id, run.start_checkpoint, "rollback")
        cumulative = await self._collect_changes(
            repo, task.source_commit, task_id, f"rollback-{run.run_number}"
        )
        now = int(time.time())
        for lineage_run in self.storage.runs(task_id):
            if lineage_run.thread_lineage_id == run.thread_lineage_id:
                self.storage.update_run(
                    task_id,
                    lineage_run.run_id,
                    thread_invalidated_at=now,
                    thread_invalidation_reason="rollback_restored_previous_file_state",
                )
        self.storage.update_run(
            task_id,
            run_id,
            status="rolled_back",
            rolled_back_at=now,
            rollback_reason="用户撤销最近一轮修改。",
        )
        updated = self.storage.update(
            task_id,
            status="rolled_back",
            finished_at=now,
            changed_files=cumulative[1],
            continuation_block_reason="",
            git_diff_stat=cumulative[2],
            cumulative_patch_sha256=self._digest(cumulative[0]),
            patch_truncated=cumulative[3],
            final_response=run.final_response,
            codex_thread_id=None,
            active_lineage_head_run_id=None,
            current_thread_lineage_id="",
            rollback_requires_fresh=True,
        )
        patch_path = self.storage.task_dir(task_id) / "changes.patch"
        patch_path.write_text(cumulative[0], encoding="utf-8")
        patch_path.chmod(0o600)
        self.storage.add_event(task_id, "worker.run_rolled_back", {"run_number": run.run_number}, run_id)
        self._write_result(task_id, run_id, cumulative[0])
        return self._result_value(updated, self.storage.load_run(task_id, run_id), cumulative[0])

    async def shutdown(self) -> None:
        for run_id, process in list(self._processes.items()):
            self._cancelled.add(run_id)
            await self._terminate(process)
        for job in self._jobs.values():
            if not job.done():
                job.cancel()
        await asyncio.gather(*self._jobs.values(), return_exceptions=True)

    async def _run_guarded(self, task_id: str, run_id: str) -> None:
        try:
            run = self.storage.load_run(task_id, run_id)
            task = self.storage.load(task_id)

            async def execute(lease: SchedulerLease) -> None:
                if run_id in self._cancelled:
                    self._finish_cancelled(task_id, run_id)
                    return
                self.storage.update_run(
                    task_id,
                    run_id,
                    slot_acquired_at=lease.acquired_at,
                    scheduler_wait_seconds=max(
                        0, lease.acquired_at - int(run.queued_at or run.created_at)
                    ),
                    queue_position=None,
                    port_range_start=lease.port_start,
                    port_range_end=lease.port_end,
                )
                await self._run(task_id, run_id)

            async def state(kind: str, payload: dict) -> None:
                if kind == "queued":
                    self.storage.update_run(
                        task_id,
                        run_id,
                        status="waiting_for_slot",
                        queue_position=payload["queue_position"],
                    )
                    self.storage.update(task_id, status="waiting_for_slot")
                    self.storage.add_event(task_id, "worker.scheduler_waiting", payload, run_id)
                elif kind == "acquired":
                    self.storage.add_event(task_id, "worker.scheduler_slot_acquired", payload, run_id)
                elif kind == "released":
                    self.storage.update_run(task_id, run_id, slot_released_at=payload["released_at"])
                    self.storage.add_event(task_id, "worker.scheduler_slot_released", payload, run_id)

            await self.scheduler.submit(
                key=f"run:{run_id}",
                resource_class=run.resource_class,
                project_key=task.project_key,
                project_write=task.mode in {"workspace"},
                callback=execute,
                on_state=state,
                enqueued_at=int(run.queued_at or run.created_at),
                conflict_keys={f"task:{task_id}"},
            )
        except asyncio.CancelledError:
            if run_id in self._cancelled:
                self._finish_cancelled(task_id, run_id)
            raise
        except Exception as exc:
            if self.storage.load_run(task_id, run_id).status == "interrupted":
                return
            safe_error = redact_text(f"Worker run failed: {exc}")[-4000:]
            now = int(time.time())
            self.storage.update_run(
                task_id,
                run_id,
                status="failed",
                finished_at=now,
                pid=None,
                process_group_id=None,
                error_summary=safe_error,
            )
            self.storage.update(
                task_id,
                status="failed",
                finished_at=now,
                pid=None,
                process_group_id=None,
                error_summary=safe_error,
            )
            self.storage.add_event(task_id, "worker.failed", {"message": safe_error}, run_id)
            self._write_result(task_id, run_id)
        finally:
            self._jobs.pop(run_id, None)
            self._processes.pop(run_id, None)
            self._cancelled.discard(run_id)
            self._run_tasks.pop(run_id, None)

    async def _run(self, task_id: str, run_id: str) -> None:
        task = self.storage.load(task_id)
        run = self.storage.update_run(task_id, run_id, status="starting", started_at=int(time.time()))
        self.storage.update(task_id, status="starting", started_at=run.started_at, finished_at=None)
        self.storage.add_event(task_id, "worker.starting", {"status": "starting"}, run_id)
        task_dir, repo = self.storage.task_dir(task_id), self.storage.task_dir(task_id) / "repo"
        if run.run_number == 1 and not repo.exists():
            await self._clone_bundle(task, task_dir, repo)
            self.storage.update(task_id, repo_available=True, continuation_block_reason="")
        repo = self._validate_repo(task_id, task)
        checkpoint, checkpoint_tree = await self._state_commit(
            repo, task_id, f"run-{run.run_number}-start"
        )
        self.storage.update_run(task_id, run_id, start_checkpoint=checkpoint)
        self.storage.add_event(
            task_id,
            "worker.checkpoint_saved",
            {
                "harness": "starting",
                "checkpoint": checkpoint,
                "tree": checkpoint_tree,
                "workspace": "captured",
                "model": "pending",
                "outcome": "not_started",
            },
            run_id,
        )
        if run_id in self._cancelled:
            self._finish_cancelled(task_id, run_id)
            return

        resume = (
            run.run_number > 1
            and run.resume_strategy == "codex_resume"
            and bool(run.codex_thread_id)
            and run.codex_thread_id == task.codex_thread_id
            and not task.rollback_requires_fresh
            and bool(run.thread_lineage_id)
            and run.thread_lineage_id == task.current_thread_lineage_id
            and run.resume_parent_run_id == task.active_lineage_head_run_id
        )
        strategy = run.resume_strategy if run.run_number > 1 else "fresh_exec"
        if strategy == "codex_resume" and not resume:
            strategy = "fresh_exec_with_context"
        prompt = self._orchestrated_prompt(
            task, run, run.prompt if resume else (run.effective_prompt or run.prompt)
        )
        outcome = await self._execute(task, run, repo, prompt, resume)
        fallback_reason = ""
        if (
            resume
            and outcome["returncode"] not in {0, None}
            and not outcome["cancelled"]
            and not outcome["timed_out"]
        ):
            fallback_reason = redact_text(
                "Codex resume failed; restoring run checkpoint before fresh execution."
            )
            self.storage.add_event(
                task_id,
                "worker.resume_failed",
                {
                    "message": fallback_reason,
                    "model": "resume_failed",
                    "harness": "restoring",
                    "workspace": "unverified",
                    "outcome": "unknown",
                    "decision": "restore_checkpoint",
                },
                run_id,
            )
            await self._checked_restore(repo, task_id, run_id, checkpoint, "resume_failure")
            strategy = "fresh_exec_with_context"
            prompt = self._orchestrated_prompt(task, run, run.effective_prompt or run.prompt)
            outcome = await self._execute(task, run, repo, prompt, False)

        run_changes = await self._collect_changes(repo, checkpoint, task_id, f"run-{run.run_number}")
        cumulative = await self._collect_changes(repo, task.source_commit, task_id, "cumulative")
        run_patch, run_files, _run_stat, run_truncated = run_changes
        cancelled, timed_out = run_id in self._cancelled or outcome["cancelled"], outcome["timed_out"]
        if cancelled:
            status, error = "cancelled", "任务已由用户取消。"
        elif timed_out:
            status, error = "timed_out", "任务超过最大运行时间，已终止。"
        elif task.mode == "analyze" and run_files:
            status, error = "policy_violation", "Analyze 模式检测到文件修改；已恢复本轮开始前状态。"
            await self._checked_restore(repo, task_id, run_id, checkpoint, "analyze")
            cumulative = await self._collect_changes(
                repo, task.source_commit, task_id, "cumulative-after-policy"
            )
        elif outcome["returncode"] == 0:
            status, error = "completed", ""
        else:
            status, error = (
                "failed",
                "\n".join(outcome["stderr"])[-4000:]
                or f"Codex exited with status {outcome['returncode']}",
            )

        cumulative_patch, cumulative_files, cumulative_stat, cumulative_truncated = cumulative
        end_hash, end_tree = await self._state_commit(repo, task_id, f"run-{run.run_number}-end")
        run_dir = self.storage.run_dir(task_id, run_id)
        for path, content in (
            (run_dir / "run.patch", run_patch),
            (run_dir / "final.md", outcome["final_response"]),
            (task_dir / "changes.patch", cumulative_patch),
            (task_dir / "final.md", outcome["final_response"]),
        ):
            path.write_text(content, encoding="utf-8")
            path.chmod(0o600)
        now = int(time.time())
        updated_run = self.storage.update_run(
            task_id,
            run_id,
            status=status,
            finished_at=now,
            exit_code=outcome["returncode"],
            pid=None,
            process_group_id=None,
            final_response=outcome["final_response"],
            error_summary=error,
            changed_files=run_files,
            git_diff_stat=_run_stat,
            patch_truncated=run_truncated,
            codex_thread_id=outcome["thread_id"] or (None if fallback_reason else run.codex_thread_id),
            resume_strategy=strategy,
            resume_fallback_reason=fallback_reason,
            start_checkpoint=checkpoint,
            end_state_hash=end_hash,
            run_patch_sha256=self._digest(run_patch),
            cumulative_patch_sha256=self._digest(cumulative_patch),
            test_summary="\n\n".join(outcome["tests"])[-10000:],
        )
        updated_task = self.storage.update(
            task_id,
            status=status,
            finished_at=now,
            exit_code=outcome["returncode"],
            pid=None,
            process_group_id=None,
            final_response=outcome["final_response"],
            error_summary=error,
            changed_files=cumulative_files,
            git_diff_stat=cumulative_stat,
            patch_truncated=cumulative_truncated,
            codex_thread_id=outcome["thread_id"] or (None if fallback_reason else task.codex_thread_id),
            test_summary="\n\n".join(outcome["tests"])[-10000:],
            cumulative_patch_sha256=self._digest(cumulative_patch),
            repo_available=True,
            continuation_block_reason="",
            active_lineage_head_run_id=run_id
            if outcome["thread_id"] and status in {"completed", "failed"}
            else task.active_lineage_head_run_id,
            current_thread_lineage_id=run.thread_lineage_id
            if outcome["thread_id"]
            else task.current_thread_lineage_id,
            rollback_requires_fresh=False if outcome["thread_id"] else task.rollback_requires_fresh,
        )
        self.storage.add_event(
            task_id,
            "worker.finished",
            {
                "status": status,
                "exit_code": outcome["returncode"],
                "harness": status,
                "model": strategy,
                "workspace": end_hash,
                "tree": end_tree,
                "patch_sha256": updated_task.cumulative_patch_sha256,
                "outcome": "succeeded" if status == "completed" else status,
            },
            run_id,
        )
        self._write_result(task_id, run_id, cumulative_patch, updated_task, updated_run)

    async def _execute(
        self, task: WorkerTaskRecord, run: WorkerRunRecord, repo: Path, prompt: str, resume: bool
    ) -> dict[str, Any]:
        command = self._codex_command(task, run, repo, resume)
        process = await asyncio.create_subprocess_exec(
            *command,
            cwd=repo,
            env=self._child_environment(task.environment_template, task.task_id, run),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        self._processes[run.run_id] = process
        self.storage.update_run(
            task.task_id, run.run_id, status="running", pid=process.pid, process_group_id=process.pid
        )
        self.storage.update(task.task_id, status="running", pid=process.pid, process_group_id=process.pid)
        self.storage.add_event(
            task.task_id, "worker.running", {"status": "running", "resume": resume}, run.run_id
        )
        if run.run_id in self._cancelled:
            await self._terminate(process)
        assert process.stdin is not None
        if process.returncode is None:
            process.stdin.write(prompt.encode("utf-8"))
            await process.stdin.drain()
        process.stdin.close()
        final_response, thread_id, stderr_tail, tests = "", None, [], []

        async def consume(stream: asyncio.StreamReader | None, source: str) -> None:
            nonlocal final_response, thread_id
            if stream is None:
                return
            while line := await stream.readline():
                text = redact_text(line.decode("utf-8", errors="replace").rstrip("\r\n"))
                self.storage.append_log(task.task_id, run.run_id, f"{source}.log", text)
                if source == "stderr":
                    stderr_tail.append(text)
                    del stderr_tail[:-30]
                    self.storage.add_event(task.task_id, "stderr", {"text": text[:20000]}, run.run_id)
                    continue
                try:
                    payload = redact_value(json.loads(text))
                except json.JSONDecodeError:
                    payload = {"type": "output.unknown", "text": text[:20000]}
                event_type = str(payload.get("type", "output.unknown"))
                if event_type.startswith("worker."):
                    event_type = "output.unknown"
                if event_type == "thread.started" and payload.get("thread_id"):
                    thread_id = str(payload["thread_id"])
                item = payload.get("item")
                if (
                    event_type == "item.completed"
                    and isinstance(item, dict)
                    and item.get("type") == "agent_message"
                ):
                    final_response = str(item.get("text", ""))
                if (
                    event_type == "item.completed"
                    and isinstance(item, dict)
                    and item.get("type") == "command_execution"
                ):
                    command_text = str(item.get("command", ""))
                    if any(
                        marker in command_text.lower()
                        for marker in ("pytest", "npm test", "npm run build", "cargo test", "go test")
                    ):
                        tests.append(
                            redact_text(
                                f"$ {command_text}\n{str(item.get('aggregated_output', ''))[-2000:]}"
                            )
                        )
                self.storage.add_event(task.task_id, event_type, payload, run.run_id)

        readers = [
            asyncio.create_task(consume(process.stdout, "stdout")),
            asyncio.create_task(consume(process.stderr, "stderr")),
        ]
        timed_out = False
        try:
            await asyncio.wait_for(
                process.wait(),
                timeout=max(0.05, run.timeout_seconds * self.settings.worker_timeout_scale),
            )
        except TimeoutError:
            timed_out = True
            await self._terminate(process)
        finally:
            orphaned = await self._cleanup_process_group(process.pid)
            if orphaned:
                self.storage.add_event(task.task_id, "worker.orphan_process_detected", {}, run.run_id)
                self.storage.add_event(task.task_id, "worker.orphan_process_cleaned", {}, run.run_id)
            try:
                await asyncio.wait_for(asyncio.gather(*readers, return_exceptions=True), timeout=5)
            except TimeoutError:
                for reader in readers:
                    reader.cancel()
                await asyncio.gather(*readers, return_exceptions=True)
            self._processes.pop(run.run_id, None)
        return {
            "returncode": process.returncode,
            "cancelled": run.run_id in self._cancelled,
            "timed_out": timed_out,
            "final_response": final_response,
            "thread_id": thread_id,
            "stderr": stderr_tail,
            "tests": tests,
        }

    async def _clone_bundle(self, task: WorkerTaskRecord, task_dir: Path, repo: Path) -> None:
        bundle = task_dir / "source.bundle"
        if (
            hashlib.sha256(bundle.read_bytes()).hexdigest() != task.bundle_sha256
            or bundle.stat().st_size != task.bundle_size
        ):
            raise RuntimeError("bundle integrity check failed")
        await self._command("git", "clone", "--no-checkout", str(bundle), str(repo), timeout=120)
        await self._git(repo, "checkout", "--detach", task.source_commit, timeout=60)
        if (await self._git(repo, "rev-parse", "HEAD")).strip() != task.source_commit:
            raise RuntimeError("source commit mismatch after clone")

    def _codex_command(
        self, task: WorkerTaskRecord, run: WorkerRunRecord, repo: Path, resume: bool
    ) -> list[str]:
        command = [self.settings.worker_codex_executable, "exec"]
        if resume:
            command.extend(
                ["resume", "--json", "--ignore-user-config", "-c", 'sandbox_mode="workspace-write"']
            )
        else:
            command.extend(
                [
                    "--json",
                    "--ignore-user-config",
                    "--color",
                    "never",
                    "-c",
                    'sandbox_mode="workspace-write"',
                    "-C",
                    str(repo),
                ]
            )
        command.extend(["-c", f'model_reasoning_effort="{self.settings.worker_reasoning_effort}"'])
        if self.settings.worker_codex_model:
            command.extend(["--model", self.settings.worker_codex_model])
        if self.settings.worker_codex_provider:
            provider = self.settings.worker_codex_provider
            command.extend(
                [
                    "-c",
                    f'model_provider="{provider}"',
                    "-c",
                    f'model_providers.{provider}.name="CheckpointHarness Provider"',
                    "-c",
                    f"model_providers.{provider}.base_url={json.dumps(self.settings.worker_codex_base_url)}",
                    "-c",
                    f'model_providers.{provider}.env_key="OPENAI_API_KEY"',
                    "-c",
                    f'model_providers.{provider}.wire_api="{self.settings.worker_codex_wire_api}"',
                ]
            )
        if resume:
            command.extend([run.codex_thread_id or "", "-"])
        else:
            command.append("-")
        return command

    def _child_environment(self, template: str, task_id: str, run: WorkerRunRecord) -> dict[str, str]:
        environment = {
            name: value
            for name, value in os.environ.items()
            if name in self.settings.codex_environment_names and value
        }
        codex_home = self.storage.task_dir(task_id) / "codex-home"
        codex_home.mkdir(mode=0o700, exist_ok=True)
        environment.update(
            {
                "HOME": str(self.settings.home_dir),
                "USER": "checkpoint-harness",
                "LOGNAME": "checkpoint-harness",
                "PATH": f"{Path(self.settings.worker_codex_executable).parent}:/usr/local/bin:/usr/bin:/bin",
                "LANG": "C.UTF-8",
                "TERM": "dumb",
                "TMPDIR": str(self.settings.tmp_dir),
                "CODEX_HOME": str(codex_home),
            }
        )
        if run.port_range_start is not None and run.port_range_end is not None:
            environment.update(
                {
                    "CHECKPOINT_AGENT_PORT_BASE": str(run.port_range_start),
                    "CHECKPOINT_AGENT_PORT_END": str(run.port_range_end),
                    "PORT": str(run.port_range_start),
                }
            )
        template_path = self.settings.environment_dir / f"{template}.env"
        if template_path.parent != self.settings.environment_dir or not template_path.is_file():
            raise RuntimeError("environment template is unavailable")
        for raw in template_path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            name, separator, value = line.partition("=")
            if not separator or not name.replace("_", "").isalnum() or not name[0].isalpha():
                raise RuntimeError("invalid environment template entry")
            environment[name] = value
        return environment

    def _orchestrated_prompt(self, task: WorkerTaskRecord, run: WorkerRunRecord, content: str) -> str:
        if task.mode == "analyze":
            mode = "不得修改任何文件。"
        else:
            mode = "可以继续修改当前隔离副本；修改不会自动应用到生产仓库。"
        port_note = (
            f"如需临时服务，优先使用端口 {run.port_range_start}-{run.port_range_end}。"
            if run.port_range_start is not None
            else ""
        )
        return (
            f"{content}\n\n[由 CheckpointHarness 提供的 Worker 边界约束]\n这是同一 Agent Task 的 Run {run.run_number}。"
            "当前目录保留前面轮次的修改。先检查现有代码和 git status，不要无故推倒已有实现。"
            "只处理本轮新增要求及必要修复。不要输出环境变量或密钥，不要访问任务目录之外的位置。"
            f"{mode}{port_note}服务必须以前台受管进程运行；不得使用 nohup、disown、setsid，Run 结束前停止临时服务。"
            "最终回答请区分本轮完成内容、累计完成内容、测试结果和仍需用户提供的信息。"
            "若且仅若缺少关键信息，请在回答末尾原样使用以下结构，其中 question 必须是简短纯文本，"
            "不要增加 reason 或其他字段：\n<CHECKPOINT_AGENT_STATUS>\n"
            '{"status":"waiting_for_input","question":"需要用户补充的明确问题"}\n'
            "</CHECKPOINT_AGENT_STATUS>"
        )

    async def _checkpoint_tree(self, repo: Path, checkpoint: str) -> str:
        if not re.fullmatch("[0-9a-f]{40}", checkpoint):
            raise ValueError("invalid checkpoint")
        # Validate the object and its parent BEFORE removing any untracked file.
        parent = (await self._git(repo, "rev-parse", "--verify", checkpoint + "^")).strip()
        if parent != (await self._git(repo, "rev-parse", "HEAD")).strip():
            raise ValueError("workspace HEAD changed since checkpoint")
        return (await self._git(repo, "rev-parse", "--verify", checkpoint + "^{tree}")).strip()

    async def _checked_restore(
        self, repo: Path, task_id: str, run_id: str, checkpoint: str, reason: str
    ) -> None:
        try:
            expected = await self._checkpoint_tree(repo, checkpoint)
            await self._restore_checkpoint(repo, checkpoint)
            actual = await self._snapshot_tree(repo, task_id, "restored")
            if actual != expected:
                raise ValueError("restored workspace differs from checkpoint")
        except (OSError, RuntimeError, ValueError, TimeoutError) as exc:
            message = "无法核实本轮恢复结果，请人工检查工作区。"
            now = int(time.time())
            self.storage.update_run(
                task_id,
                run_id,
                status="interrupted",
                finished_at=now,
                thread_invalidated_at=now,
                thread_invalidation_reason="restore_failed",
                pid=None,
                process_group_id=None,
                error_summary=message,
            )
            self.storage.update(
                task_id,
                status="interrupted",
                finished_at=now,
                pid=None,
                process_group_id=None,
                codex_thread_id=None,
                active_lineage_head_run_id=None,
                current_thread_lineage_id="",
                rollback_requires_fresh=True,
                continuation_block_reason=message,
                error_summary=message,
            )
            self.storage.add_event(
                task_id,
                "worker.restore_rejected",
                {
                    "model": "invalidated",
                    "harness": reason,
                    "workspace": "unverified",
                    "decision": "manual_inspection",
                    "outcome": "unknown",
                },
                run_id,
            )
            raise ValueError("checkpoint restoration could not be verified") from exc
        self.storage.add_event(
            task_id,
            "worker.checkpoint_restored",
            {
                "model": "invalidated",
                "harness": reason,
                "workspace": "verified",
                "checkpoint": checkpoint,
                "tree": actual,
                "decision": "fresh_context",
                "outcome": "succeeded",
            },
            run_id,
        )

    async def _snapshot_tree(self, repo: Path, task_id: str, label: str) -> str:
        index = self.storage.task_dir(task_id) / f".checkpoint-{label}.index"
        index.unlink(missing_ok=True)
        env = {**os.environ, "GIT_INDEX_FILE": str(index)}
        try:
            await self._git(repo, "read-tree", "HEAD", env=env)
            await self._git(repo, "add", "-A", "--", ".", env=env)
            return (await self._git(repo, "write-tree", env=env)).strip()
        finally:
            index.unlink(missing_ok=True)

    async def _state_commit(self, repo: Path, task_id: str, label: str) -> tuple[str, str]:
        tree = await self._snapshot_tree(repo, task_id, label)
        commit = await self._git(
            repo,
            "-c",
            "user.name=CheckpointHarness Worker",
            "-c",
            "user.email=agent@localhost",
            "commit-tree",
            tree,
            "-p",
            "HEAD",
            "-m",
            label,
        )
        return commit.strip(), tree

    async def _collect_changes(
        self, repo: Path, base: str, task_id: str, label: str
    ) -> tuple[str, list[str], str, bool]:
        index = self.storage.task_dir(task_id) / f".diff-{label}.index"
        index.unlink(missing_ok=True)
        env = {**os.environ, "GIT_INDEX_FILE": str(index)}
        try:
            await self._git(repo, "read-tree", base, env=env)
            await self._git(repo, "add", "-A", "--", ".", env=env)
            names = await self._git(repo, "diff", "--cached", "--name-only", base, env=env)
            files = sorted(value for value in names.splitlines() if value)
            patch = await self._git(
                repo, "diff", "--cached", "--binary", "--no-ext-diff", base, timeout=60, env=env
            )
            stat = await self._git(repo, "diff", "--cached", "--stat", base, env=env)
        finally:
            index.unlink(missing_ok=True)
        encoded = patch.encode()
        truncated = len(encoded) > self.settings.worker_patch_max_bytes
        if truncated:
            patch = (
                encoded[: self.settings.worker_patch_max_bytes].decode(errors="ignore")
                + "\n\n[PATCH TRUNCATED]\n"
            )
        return patch, files, stat, truncated

    async def _restore_checkpoint(self, repo: Path, checkpoint: str) -> None:
        untracked = await self._git(repo, "ls-files", "-z", "--others", "--exclude-standard")
        for relative in filter(None, untracked.split("\0")):
            target = repo / relative
            if not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
                raise RuntimeError("unsafe untracked path")
            if target.is_symlink() or target.is_file():
                target.unlink(missing_ok=True)
            elif target.is_dir():
                shutil.rmtree(target)
        await self._git(repo, "read-tree", "--reset", "-u", checkpoint)
        await self._git(repo, "reset", "--mixed", "HEAD")

    def _validate_repo(self, task_id: str, task: WorkerTaskRecord) -> Path:
        task_dir = self.storage.task_dir(task_id)
        repo = task_dir / "repo"
        if repo.is_symlink() or not repo.is_dir() or not (repo / ".git").is_dir():
            raise RuntimeError("task repository is unavailable")
        if repo.resolve() != repo or repo.parent != task_dir:
            raise RuntimeError("task repository path is invalid")
        return repo

    async def _git(
        self, repo: Path, *arguments: str, timeout: int = 30, env: dict[str, str] | None = None
    ) -> str:
        return await self._command("git", "-C", str(repo), *arguments, timeout=timeout, env=env)

    async def _command(
        self, *arguments: str, timeout: int = 30, env: dict[str, str] | None = None
    ) -> str:
        process = await asyncio.create_subprocess_exec(
            *arguments,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
        if process.returncode != 0:
            raise RuntimeError(redact_text(stderr.decode(errors="replace"))[-2000:])
        return stdout.decode(errors="replace")

    async def _terminate(self, process: asyncio.subprocess.Process) -> None:
        if process.returncode is not None:
            return
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(process.wait(), timeout=5)
        except TimeoutError:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            await process.wait()

    async def _cleanup_process_group(self, process_group_id: int) -> bool:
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

    def _finish_cancelled(self, task_id: str, run_id: str) -> None:
        run = self.storage.load_run(task_id, run_id)
        if run.status in TERMINAL_STATUSES:
            return
        now = int(time.time())
        self.storage.update_run(
            task_id,
            run_id,
            status="cancelled",
            finished_at=now,
            pid=None,
            process_group_id=None,
            error_summary="任务已由用户取消。",
        )
        self.storage.update(
            task_id,
            status="cancelled",
            finished_at=now,
            pid=None,
            process_group_id=None,
            error_summary="任务已由用户取消。",
        )
        self.storage.add_event(task_id, "worker.finished", {"status": "cancelled"}, run_id)
        self._write_result(task_id, run_id)
        self._cancelled.discard(run_id)

    def _write_result(
        self,
        task_id: str,
        run_id: str,
        patch: str | None = None,
        task: WorkerTaskRecord | None = None,
        run: WorkerRunRecord | None = None,
    ) -> None:
        task, run = task or self.storage.load(task_id), run or self.storage.load_run(task_id, run_id)
        if patch is None:
            path = self.storage.task_dir(task_id) / "changes.patch"
            patch = path.read_text(encoding="utf-8") if path.is_file() else ""
        self.storage.write_result(task_id, self._result_value(task, run, patch), run_id)

    def _result_value(self, task: WorkerTaskRecord, run: WorkerRunRecord, patch: str) -> dict[str, Any]:
        run_patch_path = self.storage.run_dir(task.task_id, run.run_id) / "run.patch"
        return {
            "task_id": task.task_id,
            "run_id": run.run_id,
            "run_number": run.run_number,
            "status": run.status,
            "source_commit": task.source_commit,
            "codex_version": self.settings.worker_codex_version,
            "worker_isolation": "git-bundle",
            "exit_code": run.exit_code,
            "final_response": run.final_response,
            "error_summary": run.error_summary,
            "changed_files": task.changed_files,
            "run_changed_files": run.changed_files,
            "git_diff_stat": task.git_diff_stat,
            "run_git_diff_stat": run.git_diff_stat,
            "changes_patch": patch,
            "run_patch": run_patch_path.read_text(encoding="utf-8") if run_patch_path.is_file() else "",
            "patch_truncated": task.patch_truncated,
            "codex_thread_id": task.codex_thread_id,
            "test_summary": run.test_summary,
            "resume_strategy": run.resume_strategy,
            "resume_fallback_reason": run.resume_fallback_reason,
            "start_checkpoint": run.start_checkpoint,
            "end_state_hash": run.end_state_hash,
            "run_patch_sha256": run.run_patch_sha256,
            "cumulative_patch_sha256": task.cumulative_patch_sha256,
            "repo_available": task.repo_available,
            "retention_deadline": task.retention_deadline,
        }

    def result(self, task_id: str, run_id: str) -> dict[str, Any]:
        run = self.storage.load_run(task_id, run_id)
        task = self.storage.load(task_id)
        if run.status == "interrupted":
            # Files in the task directory may have been replaced before metadata was committed.
            return {
                **self._result_value(task, run, ""),
                "run_patch": "",
                "changed_files": [],
                "run_changed_files": [],
                "run_patch_sha256": "",
                "end_state_hash": "",
                "test_summary": "",
                "git_diff_stat": "",
                "run_git_diff_stat": "",
                "final_response": "",
                "cumulative_patch_sha256": "",
                "codex_thread_id": None,
                "exit_code": None,
            }
        stored = self.storage.read_result(task_id, run_id)
        if stored:
            return stored
        task, run = self.storage.load(task_id), self.storage.load_run(task_id, run_id)
        path = self.storage.task_dir(task_id) / "changes.patch"
        patch = path.read_text(encoding="utf-8") if path.is_file() else ""
        return self._result_value(task, run, patch)

    @staticmethod
    def _digest(value: str) -> str:
        return hashlib.sha256(value.encode()).hexdigest() if value else ""

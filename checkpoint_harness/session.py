"""Single-process driver. The same endpoints are exercised by the failure tests."""

from hashlib import sha256
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

from fastapi.testclient import TestClient

from .context import assemble_context
from .history import AgentRun, AgentTask
from .models import TERMINAL_STATUSES


class Session:
    def __init__(self, client: TestClient, source: dict, bundle: Path, *, task_id: str | None = None):
        self.client = client
        self.store = client.app.state.worker_storage
        self.tid = task_id or str(uuid4())
        self.source = source
        self.bundle = bundle.read_bytes()
        self.task_path = f"/tasks/{self.tid}"
        self.snapshot = dict(
            task_id=self.tid,
            source_commit=source["head"],
            project_key=sha256(source["path"].encode()).hexdigest(),
            bundle_size=len(self.bundle),
            bundle_sha256=sha256(self.bundle).hexdigest(),
        )

    def post(self, path, body, *, bundle=False):
        if isinstance(body, bytes):
            name = "X-Bundle-Sha256" if bundle else "X-Content-SHA256"
            response = self.client.post(
                path,
                content=body,
                headers={"Content-Type": "application/octet-stream", name: sha256(body).hexdigest()},
            )
        else:
            response = self.client.post(path, json=body)
        response.raise_for_status()
        return response.json()

    def run(self, prompt: str, timeout=120, limit=60000):
        """Prepare bounded fallback context from persisted runs before trying native resume."""
        base = self.task_path
        if not self.store.task_exists(self.tid):
            self.post(
                "/tasks", dict(**self.snapshot, mode="workspace", prompt=prompt, timeout_seconds=timeout)
            )
            self.post(base + "/bundle", self.bundle, bundle=True)
            self.post(base + "/start", {})
            rid = self.tid
        else:
            task = self.store.load(self.tid)
            state = AgentTask(
                id=self.tid,
                prompt=task.prompt,
                changed_files=task.changed_files,
                git_diff_stat=task.git_diff_stat,
                test_summary=task.test_summary,
                rollback_requires_fresh=task.rollback_requires_fresh,
                patch_truncated=task.patch_truncated,
                current_cumulative_patch_sha256=task.cumulative_patch_sha256,
            )
            history = [
                AgentRun(
                    task_id=self.tid,
                    run_number=r.run_number,
                    user_prompt=r.prompt,
                    status=r.status,
                    final_answer=r.final_response,
                    cumulative_patch_sha256=r.cumulative_patch_sha256,
                    rolled_back_at=r.rolled_back_at,
                    thread_invalidated_at=r.thread_invalidated_at,
                    test_summary=r.test_summary,
                )
                for r in self.store.runs(self.tid)
            ]
            number = task.latest_run_number + 1
            context = assemble_context(state, history, prompt, number, limit)
            rid = str(uuid4())
            self.post(
                base + "/runs",
                dict(
                    run_id=rid,
                    run_number=number,
                    prompt=prompt,
                    effective_prompt=context.text,
                    timeout_seconds=timeout,
                    project_key=task.project_key,
                    codex_thread_id=None if task.rollback_requires_fresh else task.codex_thread_id,
                ),
            )
            self.store.add_event(self.tid, "context.prepared", context.metrics(), rid)
            self.post(base + f"/runs/{rid}/start", {})
        deadline = monotonic() + 2 * timeout + 30
        while monotonic() < deadline:
            run = self.store.load_run(self.tid, rid)
            if run.status in TERMINAL_STATUSES:
                if run.status != "completed" or run.patch_truncated:
                    raise RuntimeError(
                        f"Run {run.run_number}: {run.status}, truncated={run.patch_truncated}"
                    )
                # The result file is written immediately after the terminal status.
                if (self.store.run_dir(self.tid, rid) / "result.json").exists():
                    return self.store.read_result(self.tid, rid)
            sleep(0.03)
        raise TimeoutError("Worker did not return a complete result")

    def review(self, patch: bytes, commands: list[list[str]], *, before_test=None):
        if not patch or not commands:
            raise ValueError("Patch and verification commands are required")
        review_id = str(uuid4())
        base = "/reviews/" + review_id
        self.post(
            "/reviews",
            dict(
                **self.snapshot,
                review_id=review_id,
                patch_sha256=sha256(patch).hexdigest(),
                patch_size=len(patch),
            ),
        )
        self.post(base + "/bundle", self.bundle)
        self.post(base + "/patch", patch)
        self.post(base + "/validate", {})
        request = dict(
            attempt_id=uuid4().hex,
            profile="project",
            timeout_seconds=60,
            commands=[{"arguments": argv} for argv in commands],
            validation_only=False,
        )
        if before_test is not None:
            before_test(review_id, request)
        review = self.post(base + "/test", request)
        return review, request

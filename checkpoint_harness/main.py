import asyncio
import hashlib
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.responses import FileResponse, JSONResponse

from checkpoint_harness.config import WorkerSettings, get_worker_settings
from checkpoint_harness.models import (
    ArchiveConfirmRequest,
    ArchivePrepareRequest,
    CreateWorkerReview,
    CreateWorkerRun,
    CreateWorkerTask,
    WorkerReviewRecord,
    WorkerReviewTestRequest,
    WorkerRunRecord,
    WorkerTaskRecord,
)
from checkpoint_harness.review_runner import ReviewRunner
from checkpoint_harness.runner import WorkerRunner
from checkpoint_harness.scheduler import WeightedScheduler
from checkpoint_harness.security import (
    require_worker_auth,
    validate_review_id,
    validate_run_id,
    validate_task_id,
)
from checkpoint_harness.storage import WorkerStorage


def create_worker_app(settings: WorkerSettings | None = None, *, requeue: bool = True) -> FastAPI:
    selected = settings or get_worker_settings()
    storage = WorkerStorage(selected)
    scheduler = WeightedScheduler(
        selected.agent_scheduler_capacity,
        selected.checkpoint_agent_port_base,
        selected.checkpoint_agent_port_end,
    )
    runner = WorkerRunner(selected, storage, scheduler)
    review_runner = ReviewRunner(selected, storage, scheduler)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        selected.validate_runtime()
        storage.initialize()
        await runner.recover(requeue=requeue)
        await review_runner.recover(requeue=requeue)
        await asyncio.sleep(0)
        await scheduler.start()
        yield
        await review_runner.shutdown()
        await runner.shutdown()
        await scheduler.shutdown()

    app = FastAPI(
        title="CheckpointHarness Worker",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
        dependencies=[Depends(require_worker_auth)],
    )
    app.state.worker_settings = selected
    app.state.worker_storage = storage
    app.state.worker_runner = runner
    app.state.review_runner = review_runner
    app.state.scheduler = scheduler
    app.dependency_overrides[get_worker_settings] = lambda: selected

    @app.exception_handler(Exception)
    async def safe_exception_handler(_request: Request, _exc: Exception) -> JSONResponse:
        return JSONResponse(status_code=500, content={"detail": "worker request failed"})

    @app.get("/health")
    async def health() -> dict:
        return {"ok": True, "status": "ready", "version": selected.worker_codex_version}

    @app.get("/capabilities")
    async def capabilities() -> dict:
        templates = []
        sensitive_markers = ("KEY", "TOKEN", "SECRET", "PASSWORD", "PASS")
        for name in ("default",):
            path = selected.environment_dir / f"{name}.env"
            names = []
            if path.is_file():
                for line in path.read_text(encoding="utf-8").splitlines():
                    if line.strip() and not line.lstrip().startswith("#") and "=" in line:
                        names.append(line.split("=", 1)[0].strip().upper())
            templates.append(
                {
                    "id": name,
                    "variable_count": len(names),
                    "contains_sensitive": any(
                        marker in variable for variable in names for marker in sensitive_markers
                    ),
                }
            )
        return {
            "modes": ["analyze", "workspace"],
            "max_concurrency": selected.agent_scheduler_capacity,
            "scheduler": scheduler.snapshot(),
            "max_timeout_seconds": selected.worker_max_timeout_seconds,
            "max_bundle_bytes": selected.worker_bundle_max_bytes,
            "environment_templates": templates,
            "codex_version": selected.worker_codex_version,
            "isolation": "git-bundle",
            "network_enabled": True,
        }

    @app.post("/tasks", status_code=status.HTTP_201_CREATED)
    async def create_task(request: Request, body: CreateWorkerTask) -> dict:
        _require_content_type(request, "application/json")
        validate_task_id(body.task_id)
        if body.bundle_size > selected.worker_bundle_max_bytes:
            raise HTTPException(status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, "bundle is too large")
        if body.timeout_seconds > selected.worker_max_timeout_seconds:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "timeout exceeds worker limit")
        try:
            storage.load(body.task_id)
        except KeyError:
            pass
        else:
            raise HTTPException(status.HTTP_409_CONFLICT, "task already exists")
        run_id = body.run_id or body.task_id
        validate_run_id(run_id)
        lineage_id = body.thread_lineage_id or str(uuid.uuid4())
        values = body.model_dump(
            exclude={"run_id", "effective_prompt", "thread_lineage_id", "stage_number"}
        )
        record = WorkerTaskRecord(
            **values,
            created_at=int(time.time()),
            current_run_id=run_id,
            current_thread_lineage_id=lineage_id,
            active_lineage_head_run_id=None,
        )
        run = WorkerRunRecord(
            run_id=run_id,
            task_id=body.task_id,
            run_number=1,
            prompt=body.prompt,
            effective_prompt=body.effective_prompt or body.prompt,
            timeout_seconds=body.timeout_seconds,
            created_at=record.created_at,
            thread_lineage_id=lineage_id,
            resource_class=body.resource_class,
            execution_strategy=body.execution_strategy,
            stage_number=body.stage_number,
            max_stages=body.max_stages,
        )
        record = storage.create(record, run)
        return record.model_dump(exclude={"prompt", "pid", "process_group_id"})

    @app.post("/reviews", status_code=status.HTTP_201_CREATED)
    async def create_review(request: Request, body: CreateWorkerReview) -> dict:
        _require_content_type(request, "application/json")
        validate_review_id(body.review_id)
        validate_task_id(body.task_id)
        if (
            body.bundle_size > selected.worker_bundle_max_bytes
            or body.patch_size > selected.worker_patch_max_bytes
        ):
            raise HTTPException(status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, "review input is too large")
        now = int(time.time())
        record = WorkerReviewRecord(**body.model_dump(), created_at=now, updated_at=now)
        try:
            storage.create_review(record.model_dump())
        except FileExistsError as exc:
            existing = storage.load_review(body.review_id)
            if (
                existing.get("task_id") == body.task_id
                and existing.get("patch_sha256") == body.patch_sha256
            ):
                return existing
            raise HTTPException(status.HTTP_409_CONFLICT, "review already exists") from exc
        return record.model_dump()

    async def _upload_review_file(
        review_id: str, request: Request, name: str, digest_key: str, size_key: str, limit: int
    ) -> dict:
        validate_review_id(review_id)
        _require_content_type(request, "application/octet-stream")
        try:
            review = storage.load_review(review_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "review not found") from exc
        if review["status"] not in {"created", "uploading", "bundle_ready"}:
            raise HTTPException(status.HTTP_409_CONFLICT, "review is not accepting uploads")
        expected = review[digest_key]
        if request.headers.get("x-content-sha256", "") != expected:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "digest metadata mismatch")
        root = storage.review_dir(review_id)
        temporary, final = root / f"{name}.part", root / name
        digest, size = hashlib.sha256(), 0
        try:
            with temporary.open("wb") as handle:
                async for chunk in request.stream():
                    size += len(chunk)
                    if size > limit:
                        raise HTTPException(
                            status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, "review upload is too large"
                        )
                    digest.update(chunk)
                    handle.write(chunk)
            temporary.chmod(0o600)
            if size != int(review[size_key]) or digest.hexdigest() != expected:
                raise HTTPException(
                    status.HTTP_422_UNPROCESSABLE_CONTENT, "review upload integrity check failed"
                )
            temporary.replace(final)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
        ready = (root / "source.bundle").is_file() and (root / "patch.diff").is_file()
        updated = storage.update_review(review_id, status="bundle_ready" if ready else "uploading")
        storage.add_review_event(review_id, "review.upload_received", {"kind": name, "size": size})
        return {"review_id": review_id, "status": updated["status"], "size": size}

    @app.post("/reviews/{review_id}/bundle")
    async def upload_review_bundle(review_id: str, request: Request) -> dict:
        return await _upload_review_file(
            review_id,
            request,
            "source.bundle",
            "bundle_sha256",
            "bundle_size",
            selected.worker_bundle_max_bytes,
        )

    @app.post("/reviews/{review_id}/patch")
    async def upload_review_patch(review_id: str, request: Request) -> dict:
        return await _upload_review_file(
            review_id,
            request,
            "patch.diff",
            "patch_sha256",
            "patch_size",
            selected.worker_patch_max_bytes,
        )

    @app.post("/reviews/{review_id}/validate")
    async def validate_review(review_id: str, request: Request) -> dict:
        validate_review_id(review_id)
        _require_content_type(request, "application/json")
        try:
            return await review_runner.validate(review_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "review not found") from exc
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc

    @app.post("/reviews/{review_id}/test")
    async def test_review(review_id: str, request: Request, body: WorkerReviewTestRequest) -> dict:
        validate_review_id(review_id)
        _require_content_type(request, "application/json")
        try:
            return await review_runner.test(review_id, body)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "review not found") from exc
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc

    @app.get("/reviews/{review_id}")
    async def review_status(review_id: str) -> dict:
        validate_review_id(review_id)
        try:
            value = storage.load_review(review_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "review not found") from exc
        value.pop("pid", None)
        value.pop("process_group_id", None)
        return value

    @app.get("/reviews/{review_id}/events")
    async def review_events(review_id: str, after_seq: int = Query(default=0, ge=0)) -> dict:
        validate_review_id(review_id)
        try:
            return {"events": storage.review_events(review_id, after_seq)}
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "review not found") from exc

    @app.post("/reviews/{review_id}/cancel")
    async def cancel_review(review_id: str, request: Request) -> dict:
        validate_review_id(review_id)
        _require_content_type(request, "application/json")
        return {"review_id": review_id, "cancelled": await review_runner.cancel(review_id)}

    @app.post("/reviews/{review_id}/cleanup")
    async def cleanup_review(review_id: str, request: Request) -> dict:
        validate_review_id(review_id)
        _require_content_type(request, "application/json")
        if review_id in review_runner._processes:
            raise HTTPException(status.HTTP_409_CONFLICT, "review is active")
        try:
            with storage.review_operation(review_id):
                storage.cleanup_review(review_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "review not found") from exc
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
        return {"review_id": review_id, "cleaned": True}

    @app.post("/tasks/{task_id}/bundle")
    async def upload_bundle(task_id: str, request: Request) -> dict:
        validate_task_id(task_id)
        _require_content_type(request, "application/octet-stream")
        try:
            record = storage.load(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        if record.status != "created":
            raise HTTPException(status.HTTP_409_CONFLICT, "task is not accepting a bundle")
        content_length = request.headers.get("content-length")
        if content_length and int(content_length) > selected.worker_bundle_max_bytes:
            raise HTTPException(status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, "bundle is too large")
        expected_header = request.headers.get("x-bundle-sha256", "")
        if expected_header != record.bundle_sha256:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "bundle digest metadata mismatch")
        task_dir = storage.task_dir(task_id)
        temporary = task_dir / "source.bundle.part"
        digest = hashlib.sha256()
        size = 0
        try:
            with temporary.open("wb") as handle:
                async for chunk in request.stream():
                    size += len(chunk)
                    if size > selected.worker_bundle_max_bytes:
                        raise HTTPException(
                            status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, "bundle is too large"
                        )
                    digest.update(chunk)
                    handle.write(chunk)
            temporary.chmod(0o600)
            if size != record.bundle_size or digest.hexdigest() != record.bundle_sha256:
                raise HTTPException(
                    status.HTTP_422_UNPROCESSABLE_CONTENT, "bundle integrity check failed"
                )
            temporary.replace(task_dir / "source.bundle")
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
        updated = storage.update(task_id, status="bundle_ready")
        storage.add_event(task_id, "worker.bundle_ready", {"size": size})
        return {"task_id": task_id, "status": updated.status, "size": size}

    @app.post("/tasks/{task_id}/start", status_code=status.HTTP_202_ACCEPTED)
    async def start_task(task_id: str, request: Request) -> dict:
        validate_task_id(task_id)
        _require_content_type(request, "application/json")
        try:
            record = await runner.start_task(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        except ValueError as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
        return {"task_id": task_id, "status": record.status}

    @app.get("/tasks/storage/summary")
    async def storage_summary() -> dict:
        return storage.storage_summary()

    @app.post("/tasks/storage/scan")
    async def storage_scan_all(request: Request) -> dict:
        _require_content_type(request, "application/json")
        return storage.storage_summary()

    @app.get("/tasks/{task_id}/storage")
    async def task_storage(task_id: str) -> dict:
        validate_task_id(task_id)
        try:
            return storage.storage_scan(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc

    @app.get("/tasks/{task_id}/archive-manifest")
    async def archive_manifest(task_id: str) -> dict:
        validate_task_id(task_id)
        try:
            return storage.archive_manifest(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc

    @app.get("/tasks/{task_id}/artifacts/cumulative")
    async def cumulative_artifact(task_id: str) -> FileResponse:
        validate_task_id(task_id)
        try:
            path = storage.artifact_path(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "artifact not found") from exc
        return FileResponse(path, media_type="text/x-diff", filename="cumulative.patch")

    @app.get("/tasks/{task_id}/runs/{run_id}/artifact")
    async def run_artifact(task_id: str, run_id: str) -> FileResponse:
        validate_task_id(task_id)
        validate_run_id(run_id)
        try:
            path = storage.artifact_path(task_id, run_id=run_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "artifact not found") from exc
        return FileResponse(path, media_type="text/x-diff", filename=f"run-{run_id}.patch")

    @app.post("/tasks/{task_id}/archive/prepare")
    async def prepare_archive(task_id: str, request: Request, body: ArchivePrepareRequest) -> dict:
        validate_task_id(task_id)
        _require_content_type(request, "application/json")
        try:
            return storage.prepare_archive(task_id, body.cumulative_patch_sha256, runner.active_run_ids)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc

    @app.post("/tasks/{task_id}/archive")
    async def archive_task(task_id: str, request: Request, body: ArchiveConfirmRequest) -> dict:
        validate_task_id(task_id)
        _require_content_type(request, "application/json")
        try:
            return storage.purge_archived_task(
                task_id,
                body.confirmation_token,
                body.manifest_sha256,
                body.cumulative_patch_sha256,
                runner.active_run_ids,
            )
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc

    @app.get("/tasks/{task_id}")
    async def task_status(task_id: str) -> dict:
        validate_task_id(task_id)
        try:
            record = storage.load(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        repo = storage.task_dir(task_id) / "repo"
        available = repo.is_dir() and not repo.is_symlink() and (repo / ".git").is_dir()
        return record.model_dump(exclude={"prompt", "pid", "process_group_id"}) | {
            "pid": record.pid,
            "process_group_id": record.process_group_id,
            "repo_available": available,
            "continuable": available
            and record.status
            not in {
                "queued",
                "waiting_for_slot",
                "starting",
                "running",
                "interrupted",
            },
            "continuation_block_reason": record.continuation_block_reason
            if available
            else "Worker 任务副本不存在或已损坏。",
        }

    @app.post("/tasks/{task_id}/runs", status_code=status.HTTP_201_CREATED)
    async def create_run(task_id: str, request: Request, body: CreateWorkerRun) -> dict:
        validate_task_id(task_id)
        validate_run_id(body.run_id)
        _require_content_type(request, "application/json")
        try:
            task = storage.load(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        if body.timeout_seconds > selected.worker_max_timeout_seconds:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "timeout exceeds worker limit")
        if not task.project_key:
            task = storage.update(task_id, project_key=body.project_key)
        if body.project_key != task.project_key:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, "project key is not bound to this task"
            )
        if body.resource_class != task.resource_class:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, "resource class cannot change between runs"
            )
        if body.execution_strategy != task.execution_strategy or body.max_stages != task.max_stages:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, "execution strategy cannot change between runs"
            )
        if body.run_number <= task.latest_run_number:
            try:
                existing = storage.load_run(task_id, body.run_id)
                return existing.model_dump(
                    exclude={"prompt", "effective_prompt", "pid", "process_group_id"}
                )
            except KeyError as exc:
                raise HTTPException(
                    status.HTTP_409_CONFLICT, "run number is not newer than the worker state"
                ) from exc
        if task.status == "interrupted":
            raise HTTPException(status.HTTP_409_CONFLICT, "interrupted run requires explicit rollback")
        if task.status in {"queued", "waiting_for_slot", "starting", "running"}:
            raise HTTPException(status.HTTP_409_CONFLICT, "task has an active run")
        repo = storage.task_dir(task_id) / "repo"
        if repo.is_symlink() or not (repo / ".git").is_dir():
            raise HTTPException(status.HTTP_409_CONFLICT, "task repository is unavailable")
        strategy = body.resume_strategy or (
            "codex_resume" if body.codex_thread_id else "fresh_exec_with_context"
        )
        lineage_id = body.thread_lineage_id or task.current_thread_lineage_id or str(uuid.uuid4())
        resume_parent_run_id = body.resume_parent_run_id or (
            task.active_lineage_head_run_id if strategy == "codex_resume" else None
        )
        if strategy == "codex_resume" and not body.codex_thread_id:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "resume requires a thread id")
        if strategy != "codex_resume" and body.codex_thread_id:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, "fresh execution cannot accept a thread id"
            )
        if body.codex_thread_id and body.codex_thread_id != task.codex_thread_id:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, "thread id is not bound to this task"
            )
        if strategy == "codex_resume" and (
            task.rollback_requires_fresh
            or (task.current_thread_lineage_id and lineage_id != task.current_thread_lineage_id)
            or (
                task.active_lineage_head_run_id
                and resume_parent_run_id != task.active_lineage_head_run_id
            )
        ):
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "thread lineage is not resumable")
        if strategy == "rollback_fresh_exec" and not task.rollback_requires_fresh:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, "rollback fresh execution is not required"
            )
        run = WorkerRunRecord(
            run_id=body.run_id,
            task_id=task_id,
            run_number=body.run_number,
            prompt=body.prompt,
            effective_prompt=body.effective_prompt,
            timeout_seconds=body.timeout_seconds,
            codex_thread_id=body.codex_thread_id,
            created_at=int(time.time()),
            resume_strategy=strategy,
            resume_parent_run_id=resume_parent_run_id,
            thread_lineage_id=lineage_id,
            resource_class=body.resource_class,
            execution_strategy=body.execution_strategy,
            stage_number=body.stage_number,
            max_stages=body.max_stages,
        )
        try:
            created = storage.create_run(task_id, run)
        except FileExistsError as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, "run already exists") from exc
        storage.update(
            task_id,
            current_run_id=run.run_id,
            latest_run_number=run.run_number,
            status="created",
            current_thread_lineage_id=lineage_id,
        )
        return created.model_dump(exclude={"prompt", "effective_prompt", "pid", "process_group_id"})

    @app.get("/tasks/{task_id}/runs")
    async def list_runs(task_id: str) -> dict:
        validate_task_id(task_id)
        try:
            values = storage.runs(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        return {
            "runs": [
                value.model_dump(exclude={"prompt", "effective_prompt", "pid", "process_group_id"})
                for value in values
            ]
        }

    @app.get("/tasks/{task_id}/runs/{run_id}")
    async def run_status(task_id: str, run_id: str) -> dict:
        validate_task_id(task_id)
        validate_run_id(run_id)
        try:
            run = storage.load_run(task_id, run_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "run not found") from exc
        return run.model_dump(exclude={"prompt", "effective_prompt", "pid", "process_group_id"}) | {
            "pid": run.pid,
            "process_group_id": run.process_group_id,
        }

    @app.post("/tasks/{task_id}/runs/{run_id}/start", status_code=status.HTTP_202_ACCEPTED)
    async def start_run(task_id: str, run_id: str, request: Request) -> dict:
        validate_task_id(task_id)
        validate_run_id(run_id)
        _require_content_type(request, "application/json")
        try:
            run = await runner.start_run(task_id, run_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "run not found") from exc
        except ValueError as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
        return {"task_id": task_id, "run_id": run_id, "status": run.status}

    @app.get("/tasks/{task_id}/runs/{run_id}/events")
    async def run_events(task_id: str, run_id: str, after_seq: int = Query(default=0, ge=0)) -> dict:
        validate_task_id(task_id)
        validate_run_id(run_id)
        try:
            events = storage.run_events(task_id, run_id, after_seq)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "run not found") from exc
        return {"events": [event.model_dump() for event in events]}

    @app.post("/tasks/{task_id}/runs/{run_id}/cancel")
    async def cancel_run(task_id: str, run_id: str, request: Request) -> dict:
        validate_task_id(task_id)
        validate_run_id(run_id)
        _require_content_type(request, "application/json")
        try:
            cancelled = await runner.cancel(task_id, run_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "run not found") from exc
        return {"task_id": task_id, "run_id": run_id, "cancelled": cancelled}

    @app.post("/tasks/{task_id}/runs/{run_id}/rollback")
    async def rollback_run(task_id: str, run_id: str, request: Request) -> dict:
        validate_task_id(task_id)
        validate_run_id(run_id)
        _require_content_type(request, "application/json")
        try:
            return await runner.rollback(task_id, run_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "run not found") from exc
        except ValueError as exc:
            raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc

    @app.get("/tasks/{task_id}/runs/{run_id}/result")
    async def run_result(task_id: str, run_id: str) -> dict:
        validate_task_id(task_id)
        validate_run_id(run_id)
        try:
            run = storage.load_run(task_id, run_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "run not found") from exc
        if run.status not in {
            "completed",
            "failed",
            "cancelled",
            "timed_out",
            "policy_violation",
            "interrupted",
            "rolled_back",
        }:
            raise HTTPException(status.HTTP_409_CONFLICT, "run is not finished")
        return runner.result(task_id, run_id)

    @app.get("/tasks/{task_id}/events")
    async def task_events(task_id: str, after_seq: int = Query(default=0, ge=0)) -> dict:
        validate_task_id(task_id)
        try:
            events = storage.events(task_id, after_seq)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        return {"events": [event.model_dump() for event in events]}

    @app.post("/tasks/{task_id}/cancel")
    async def cancel_task(task_id: str, request: Request) -> dict:
        validate_task_id(task_id)
        _require_content_type(request, "application/json")
        try:
            cancelled = await runner.cancel(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        return {"task_id": task_id, "cancelled": cancelled}

    @app.get("/tasks/{task_id}/result")
    async def task_result(task_id: str) -> dict:
        validate_task_id(task_id)
        try:
            record = storage.load(task_id)
        except KeyError as exc:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "task not found") from exc
        if record.status not in {
            "completed",
            "failed",
            "cancelled",
            "timed_out",
            "policy_violation",
            "interrupted",
            "rolled_back",
        }:
            raise HTTPException(status.HTTP_409_CONFLICT, "task is not finished")
        run = storage.current_run(task_id)
        if run is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "run not found")
        return runner.result(task_id, run.run_id)

    return app


def _require_content_type(request: Request, expected: str) -> None:
    actual = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if actual != expected:
        raise HTTPException(status.HTTP_415_UNSUPPORTED_MEDIA_TYPE, f"content type must be {expected}")


app = create_worker_app()

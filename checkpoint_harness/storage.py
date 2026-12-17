import fcntl
import hashlib
import json
import os
import secrets
import shutil
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from checkpoint_harness.config import WorkerSettings
from checkpoint_harness.models import WorkerEvent, WorkerRunRecord, WorkerTaskRecord
from checkpoint_harness.security import redact_value, safe_json_dump, validate_run_id, validate_task_id

EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


class WorkerStorage:
    def __init__(self, settings: WorkerSettings) -> None:
        self.settings = settings
        self._lock = threading.RLock()

    def initialize(self) -> None:
        for path in (
            self.settings.data_dir,
            self.settings.task_root,
            self.settings.lock_root,
            self.settings.purge_root,
            self.settings.review_root,
            self.settings.home_dir,
            self.settings.tmp_dir,
        ):
            path.mkdir(parents=True, exist_ok=True, mode=0o700)
            path.chmod(0o700)
        for task_dir in self.settings.task_root.iterdir():
            metadata = task_dir / "metadata.json"
            if not task_dir.is_dir() or task_dir.is_symlink() or not metadata.is_file():
                continue
            record = self.load(task_dir.name)
            self._ensure_legacy_run(record)
            run = self.current_run(record.task_id)
            if record.status in {"starting", "running"} or (
                run and run.status in {"starting", "running"}
            ):
                now = int(time.time())
                self.update(
                    record.task_id,
                    status="interrupted",
                    finished_at=now,
                    pid=None,
                    process_group_id=None,
                    error_summary="Worker 已重启，请核实上次执行状态。",
                )
                if run and run.status in {"starting", "running"}:
                    self.update_run(
                        record.task_id,
                        run.run_id,
                        status="interrupted",
                        finished_at=now,
                        pid=None,
                        process_group_id=None,
                        error_summary="Worker 已重启，请核实上次执行状态。",
                    )
        for review_dir in self.settings.review_root.iterdir():
            metadata = review_dir / "metadata.json"
            if review_dir.is_dir() and not review_dir.is_symlink() and metadata.is_file():
                value = json.loads(metadata.read_text(encoding="utf-8"))
                if value.get("status") in {"validating", "testing"}:
                    value.update(
                        status="interrupted",
                        test_status="interrupted",
                        pid=None,
                        process_group_id=None,
                        error_summary="Worker 服务重启，Review 运行状态已中断。",
                        updated_at=int(time.time()),
                    )
                    safe_json_dump(metadata, value)

    def task_dir(self, task_id: str) -> Path:
        validate_task_id(task_id)
        path = self.settings.task_root / task_id
        if path.parent != self.settings.task_root:
            raise ValueError("invalid task path")
        return path

    def task_exists(self, task_id: str) -> bool:
        path = self.task_dir(task_id)
        return path.is_dir() and not path.is_symlink()

    @contextmanager
    def task_operation(self, task_id: str, *, blocking: bool = False):
        validate_task_id(task_id)
        lock_path = self.settings.lock_root / f"{task_id}.lock"
        descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            operation = fcntl.LOCK_EX
            if not blocking:
                operation |= fcntl.LOCK_NB
            try:
                fcntl.flock(descriptor, operation)
            except BlockingIOError as exc:
                raise RuntimeError("task operation is already active") from exc
            yield
        finally:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
            os.close(descriptor)

    def run_dir(self, task_id: str, run_id: str) -> Path:
        validate_run_id(run_id)
        path = self.task_dir(task_id) / "runs" / run_id
        if path.parent.parent != self.task_dir(task_id):
            raise ValueError("invalid run path")
        return path

    def review_dir(self, review_id: str) -> Path:
        from checkpoint_harness.security import validate_review_id

        validate_review_id(review_id)
        path = self.settings.review_root / review_id
        if path.parent != self.settings.review_root:
            raise ValueError("invalid review path")
        return path

    @contextmanager
    def review_operation(self, review_id: str, *, blocking: bool = False):
        from checkpoint_harness.security import validate_review_id

        validate_review_id(review_id)
        lock_path = self.settings.lock_root / f"review-{review_id}.lock"
        descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            operation = fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB)
            try:
                fcntl.flock(descriptor, operation)
            except BlockingIOError as exc:
                raise RuntimeError("review operation is already active") from exc
            yield
        finally:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
            os.close(descriptor)

    def create_review(self, value: dict[str, Any]) -> dict[str, Any]:
        root = self.review_dir(str(value["review_id"]))
        if root.exists():
            raise FileExistsError(str(value["review_id"]))
        root.mkdir(mode=0o700)
        for name in ("events.jsonl", "test.log"):
            (root / name).touch(mode=0o600)
        safe_json_dump(root / "metadata.json", value)
        return value

    def load_review(self, review_id: str) -> dict[str, Any]:
        path = self.review_dir(review_id) / "metadata.json"
        if not path.is_file() or path.is_symlink():
            raise KeyError(review_id)
        return json.loads(path.read_text(encoding="utf-8"))

    def update_review(self, review_id: str, **fields: Any) -> dict[str, Any]:
        with self._lock:
            value = self.load_review(review_id)
            value.update(redact_value(fields), updated_at=int(time.time()))
            safe_json_dump(self.review_dir(review_id) / "metadata.json", value)
        return value

    def add_review_event(
        self, review_id: str, event_type: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        with self._lock:
            value = self.load_review(review_id)
            event = {
                "seq": int(value.get("last_event_seq", 0)) + 1,
                "timestamp": int(time.time()),
                "timestamp_ns": time.time_ns(),
                "event_type": event_type,
                "payload": redact_value(payload),
            }
            path = self.review_dir(review_id) / "events.jsonl"
            with path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(event, ensure_ascii=False) + "\n")
            path.chmod(0o600)
            self.update_review(review_id, last_event_seq=event["seq"])
        return event

    def review_events(self, review_id: str, after_seq: int = 0) -> list[dict[str, Any]]:
        path = self.review_dir(review_id) / "events.jsonl"
        if not path.is_file():
            raise KeyError(review_id)
        return [
            json.loads(line)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line and int(json.loads(line)["seq"]) > after_seq
        ]

    def cleanup_review(self, review_id: str) -> None:
        root = self.review_dir(review_id)
        if not root.is_dir() or root.is_symlink() or root.resolve() != root:
            raise ValueError("invalid review directory")
        shutil.rmtree(root)

    def create(self, record: WorkerTaskRecord, run: WorkerRunRecord | None = None) -> WorkerTaskRecord:
        task_dir = self.task_dir(record.task_id)
        with self._lock:
            task_dir.mkdir(mode=0o700)
            task_dir.chmod(0o700)
            selected_run = run or WorkerRunRecord(
                run_id=record.current_run_id or record.task_id,
                task_id=record.task_id,
                run_number=1,
                prompt=record.prompt,
                effective_prompt=record.prompt,
                timeout_seconds=record.timeout_seconds,
                created_at=record.created_at,
                status=record.status,
            )
            record = record.model_copy(
                update={
                    "current_run_id": selected_run.run_id,
                    "latest_run_number": 1,
                    "retention_deadline": record.retention_deadline or record.created_at + 7_776_000,
                }
            )
            safe_json_dump(task_dir / "metadata.json", record.model_dump())
            for name in ("events.jsonl", "stdout.log", "stderr.log"):
                (task_dir / name).touch(mode=0o600, exist_ok=False)
            self.create_run(record.task_id, selected_run)
        return record

    def load(self, task_id: str) -> WorkerTaskRecord:
        path = self.task_dir(task_id) / "metadata.json"
        if not path.is_file():
            raise KeyError(task_id)
        return WorkerTaskRecord.model_validate_json(path.read_text(encoding="utf-8"))

    def task_records(self) -> list[WorkerTaskRecord]:
        values: list[WorkerTaskRecord] = []
        for path in self.settings.task_root.iterdir():
            if path.is_dir() and not path.is_symlink() and (path / "metadata.json").is_file():
                try:
                    values.append(self.load(path.name))
                except (KeyError, ValueError):
                    continue
        return sorted(
            values,
            key=lambda value: (
                self.current_run(value.task_id).queued_at or value.created_at,
                value.created_at,
            ),
        )

    def review_records(self) -> list[dict[str, Any]]:
        values: list[dict[str, Any]] = []
        for path in self.settings.review_root.iterdir():
            if path.is_dir() and not path.is_symlink() and (path / "metadata.json").is_file():
                try:
                    values.append(self.load_review(path.name))
                except (KeyError, ValueError, json.JSONDecodeError):
                    continue
        return values

    def update(self, task_id: str, **fields: Any) -> WorkerTaskRecord:
        with self._lock:
            record = self.load(task_id)
            updated = record.model_copy(update=redact_value(fields))
            safe_json_dump(self.task_dir(task_id) / "metadata.json", updated.model_dump())
        return updated

    def create_run(self, task_id: str, run: WorkerRunRecord) -> WorkerRunRecord:
        run_dir = self.run_dir(task_id, run.run_id)
        with self._lock:
            if run_dir.exists():
                existing = self.load_run(task_id, run.run_id)
                if existing.run_number == run.run_number and existing.prompt == run.prompt:
                    return existing
                raise FileExistsError(run.run_id)
            (self.task_dir(task_id) / "runs").mkdir(mode=0o700, exist_ok=True)
            run_dir.mkdir(mode=0o700)
            safe_json_dump(run_dir / "metadata.json", run.model_dump())
            for name in ("events.jsonl", "stdout.log", "stderr.log"):
                (run_dir / name).touch(mode=0o600, exist_ok=False)
        return run

    def load_run(self, task_id: str, run_id: str) -> WorkerRunRecord:
        path = self.run_dir(task_id, run_id) / "metadata.json"
        if not path.is_file():
            raise KeyError(run_id)
        return WorkerRunRecord.model_validate_json(path.read_text(encoding="utf-8"))

    def update_run(self, task_id: str, run_id: str, **fields: Any) -> WorkerRunRecord:
        with self._lock:
            run = self.load_run(task_id, run_id)
            updated = run.model_copy(update=redact_value(fields))
            safe_json_dump(self.run_dir(task_id, run_id) / "metadata.json", updated.model_dump())
        return updated

    def runs(self, task_id: str) -> list[WorkerRunRecord]:
        root = self.task_dir(task_id) / "runs"
        if not root.is_dir():
            return []
        values = [
            self.load_run(task_id, path.name)
            for path in root.iterdir()
            if path.is_dir() and not path.is_symlink()
        ]
        return sorted(values, key=lambda value: value.run_number)

    def current_run(self, task_id: str) -> WorkerRunRecord | None:
        task = self.load(task_id)
        if not task.current_run_id:
            return None
        try:
            return self.load_run(task_id, task.current_run_id)
        except KeyError:
            return None

    def add_event(
        self, task_id: str, event_type: str, payload: dict[str, Any], run_id: str | None = None
    ) -> WorkerEvent:
        with self._lock:
            record = self.load(task_id)
            selected = run_id or record.current_run_id
            run = self.load_run(task_id, selected)
            event = WorkerEvent(
                seq=record.last_event_seq + 1,
                timestamp=int(time.time()),
                timestamp_ns=time.time_ns(),
                event_type=event_type,
                payload=redact_value(payload),
                run_id=run.run_id,
                run_number=run.run_number,
                run_event_seq=run.event_count + 1,
            )
            encoded = event.model_dump_json() + "\n"
            for path in (
                self.task_dir(task_id) / "events.jsonl",
                self.run_dir(task_id, selected) / "events.jsonl",
            ):
                with path.open("a", encoding="utf-8") as handle:
                    handle.write(encoded)
                os.chmod(path, 0o600)
            self.update(task_id, last_event_seq=event.seq)
            self.update_run(task_id, selected, event_count=event.run_event_seq)
        return event

    def events(self, task_id: str, after_seq: int = 0) -> list[WorkerEvent]:
        path = self.task_dir(task_id) / "events.jsonl"
        if not path.is_file():
            raise KeyError(task_id)
        return [
            event
            for line in path.read_text(encoding="utf-8").splitlines()
            if (event := WorkerEvent.model_validate_json(line)).seq > after_seq
        ]

    def run_events(self, task_id: str, run_id: str, after_seq: int = 0) -> list[WorkerEvent]:
        path = self.run_dir(task_id, run_id) / "events.jsonl"
        if not path.is_file():
            raise KeyError(run_id)
        return [
            event
            for line in path.read_text(encoding="utf-8").splitlines()
            if (event := WorkerEvent.model_validate_json(line)).run_event_seq > after_seq
        ]

    def append_log(self, task_id: str, run_id: str, name: str, text: str) -> None:
        if name not in {"stdout.log", "stderr.log"}:
            raise ValueError("invalid log")
        for path in (self.task_dir(task_id) / name, self.run_dir(task_id, run_id) / name):
            with path.open("a", encoding="utf-8") as handle:
                handle.write(text + "\n")
            os.chmod(path, 0o600)

    def write_result(self, task_id: str, value: dict[str, Any], run_id: str | None = None) -> None:
        safe_json_dump(self.task_dir(task_id) / "result.json", value)
        if run_id:
            safe_json_dump(self.run_dir(task_id, run_id) / "result.json", value)

    def read_result(self, task_id: str, run_id: str | None = None) -> dict[str, Any]:
        path = (
            self.run_dir(task_id, run_id) / "result.json"
            if run_id
            else self.task_dir(task_id) / "result.json"
        )
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}

    def storage_scan(self, task_id: str) -> dict[str, Any]:
        root = self.task_dir(task_id)
        if not root.is_dir() or root.is_symlink():
            raise KeyError(task_id)
        deadline = time.monotonic() + self.settings.worker_storage_scan_timeout_seconds
        max_files = self.settings.worker_storage_scan_max_files
        cache_names = {
            ".venv",
            "venv",
            "node_modules",
            ".cache",
            "__pycache__",
            ".pytest_cache",
            ".mypy_cache",
            ".ruff_cache",
            "dist",
            "build",
            ".next",
            ".turbo",
        }
        values: dict[str, Any] = {
            "task_id": task_id,
            "total_bytes": 0,
            "repo_bytes": 0,
            "artifacts_bytes": 0,
            "cache_bytes": 0,
            "file_count": 0,
            "directory_count": 1,
            "symlink_count": 0,
            "last_modified_at": int(root.lstat().st_mtime),
            "has_venv": False,
            "has_node_modules": False,
            "large_files": [],
            "partial": False,
            "partial_reason": "",
            "complete": False,
            "scanned_at": int(time.time()),
        }
        stack: list[tuple[Path, tuple[str, ...]]] = [(root, ())]
        while stack:
            if time.monotonic() > deadline:
                values.update(partial=True, partial_reason="scan_timeout")
                break
            directory, relative_parts = stack.pop()
            try:
                entries = list(os.scandir(directory))
            except OSError:
                values.update(partial=True, partial_reason="unreadable_entry")
                continue
            for entry in entries:
                if values["file_count"] + values["directory_count"] >= max_files:
                    values.update(partial=True, partial_reason="file_limit")
                    stack.clear()
                    break
                parts = relative_parts + (entry.name,)
                try:
                    stat_value = entry.stat(follow_symlinks=False)
                except OSError:
                    values.update(partial=True, partial_reason="unreadable_entry")
                    continue
                values["last_modified_at"] = max(values["last_modified_at"], int(stat_value.st_mtime))
                if entry.is_symlink():
                    values["symlink_count"] += 1
                    size = stat_value.st_size
                    values["file_count"] += 1
                elif entry.is_dir(follow_symlinks=False):
                    values["directory_count"] += 1
                    stack.append((Path(entry.path), parts))
                    continue
                elif entry.is_file(follow_symlinks=False):
                    size = stat_value.st_size
                    values["file_count"] += 1
                else:
                    continue
                values["total_bytes"] += size
                in_repo = bool(parts and parts[0] == "repo")
                in_cache = in_repo and any(value in cache_names for value in parts[1:-1])
                if in_repo:
                    values["repo_bytes"] += size
                else:
                    values["artifacts_bytes"] += size
                if in_cache:
                    values["cache_bytes"] += size
                values["has_venv"] = values["has_venv"] or ".venv" in parts or "venv" in parts
                values["has_node_modules"] = values["has_node_modules"] or "node_modules" in parts
                if (
                    size >= self.settings.worker_storage_large_file_bytes
                    and len(values["large_files"]) < 20
                ):
                    values["large_files"].append({"path": "/".join(parts), "size_bytes": size})
        repo = root / "repo"
        values["complete"] = (
            not values["partial"]
            and (root / "metadata.json").is_file()
            and repo.is_dir()
            and not repo.is_symlink()
            and (repo / ".git").is_dir()
        )
        return values

    def storage_summary(self) -> dict[str, Any]:
        tasks: list[dict[str, Any]] = []
        errors: list[dict[str, str]] = []
        for entry in self.settings.task_root.iterdir():
            if entry.is_symlink() or not entry.is_dir():
                errors.append({"task_id": entry.name, "error": "invalid_task_directory"})
                continue
            try:
                validate_task_id(entry.name)
                tasks.append(self.storage_scan(entry.name))
            except Exception as exc:
                errors.append({"task_id": entry.name, "error": type(exc).__name__})
        return {
            "tasks": tasks,
            "errors": errors,
            "task_count": len(tasks),
            "total_bytes": sum(int(value["total_bytes"]) for value in tasks),
            "repo_bytes": sum(int(value["repo_bytes"]) for value in tasks),
            "artifacts_bytes": sum(int(value["artifacts_bytes"]) for value in tasks),
            "cache_bytes": sum(int(value["cache_bytes"]) for value in tasks),
            "scanned_at": int(time.time()),
        }

    def archive_manifest(self, task_id: str) -> dict[str, Any]:
        task = self.load(task_id)
        artifacts: list[dict[str, Any]] = []
        cumulative = self.task_dir(task_id) / "changes.patch"
        if cumulative.is_file() and not cumulative.is_symlink():
            artifacts.append(self._artifact_entry("cumulative.patch", cumulative))
        for run in self.runs(task_id):
            patch = self.run_dir(task_id, run.run_id) / "run.patch"
            if patch.is_file() and not patch.is_symlink():
                artifacts.append(
                    self._artifact_entry(f"runs/run-{run.run_number}.patch", patch, run.run_id)
                )
        return {
            "task_id": task_id,
            "source_commit": task.source_commit,
            "run_count": len(self.runs(task_id)),
            "codex_version": self.settings.worker_codex_version,
            "artifacts": artifacts,
            "cumulative_patch_sha256": self._sha256(cumulative)
            if cumulative.is_file()
            else hashlib.sha256(b"").hexdigest(),
        }

    def artifact_path(self, task_id: str, *, run_id: str | None = None) -> Path:
        path = (
            self.run_dir(task_id, run_id) / "changes.patch"
            if run_id
            else self.task_dir(task_id) / "changes.patch"
        )
        if not path.is_file() or path.is_symlink():
            raise KeyError(run_id or task_id)
        return path

    def prepare_archive(
        self, task_id: str, expected_patch_sha256: str, active_run_ids: set[str]
    ) -> dict[str, Any]:
        with self.task_operation(task_id):
            task = self.load(task_id)
            if (
                task.status in {"queued", "waiting_for_slot", "starting", "running"}
                or task.current_run_id in active_run_ids
            ):
                raise ValueError("task has an active run")
            manifest = self.archive_manifest(task_id)
            if not secrets.compare_digest(manifest["cumulative_patch_sha256"], expected_patch_sha256):
                raise ValueError("cumulative patch digest mismatch")
            token = secrets.token_urlsafe(32)
            confirmation = {
                "token_hash": hashlib.sha256(token.encode()).hexdigest(),
                "expires_at": int(time.time()) + self.settings.worker_archive_confirmation_ttl_seconds,
                "cumulative_patch_sha256": expected_patch_sha256,
            }
            safe_json_dump(self.settings.lock_root / f"{task_id}.archive.json", confirmation)
            return {
                "confirmation_token": token,
                "expires_at": confirmation["expires_at"],
                "manifest": manifest,
            }

    def purge_archived_task(
        self,
        task_id: str,
        confirmation_token: str,
        manifest_sha256: str,
        cumulative_patch_sha256: str,
        active_run_ids: set[str],
    ) -> dict[str, Any]:
        with self.task_operation(task_id):
            task_dir = self.task_dir(task_id)
            if not task_dir.exists():
                return {
                    "task_id": task_id,
                    "status": "purged",
                    "repo_available": False,
                    "idempotent": True,
                }
            if task_dir.is_symlink() or task_dir.resolve() == self.settings.task_root.resolve():
                raise ValueError("unsafe task directory")
            task = self.load(task_id)
            if (
                task.status in {"queued", "waiting_for_slot", "starting", "running"}
                or task.current_run_id in active_run_ids
            ):
                raise ValueError("task has an active run")
            confirmation_path = self.settings.lock_root / f"{task_id}.archive.json"
            try:
                confirmation = json.loads(confirmation_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise ValueError("archive confirmation is unavailable") from exc
            if int(confirmation.get("expires_at", 0)) < int(time.time()):
                raise ValueError("archive confirmation expired")
            supplied = hashlib.sha256(confirmation_token.encode()).hexdigest()
            if not secrets.compare_digest(supplied, str(confirmation.get("token_hash", ""))):
                raise ValueError("archive confirmation rejected")
            if not secrets.compare_digest(
                cumulative_patch_sha256, str(confirmation.get("cumulative_patch_sha256", ""))
            ):
                raise ValueError("cumulative patch digest mismatch")
            current_patch = task_dir / "changes.patch"
            current_digest = (
                self._sha256(current_patch)
                if current_patch.is_file() and not current_patch.is_symlink()
                else EMPTY_SHA256
            )
            if not secrets.compare_digest(current_digest, cumulative_patch_sha256):
                raise ValueError("cumulative patch changed after archive preparation")
            if len(manifest_sha256) != 64:
                raise ValueError("invalid manifest digest")
            destination = self.settings.purge_root / task_id
            if destination.exists():
                raise ValueError("purge staging directory already exists")
            os.replace(task_dir, destination)
            try:
                shutil.rmtree(destination)
            except Exception:
                raise RuntimeError("task moved to purge staging but cleanup failed")
            confirmation_path.unlink(missing_ok=True)
            return {"task_id": task_id, "status": "purged", "repo_available": False, "idempotent": False}

    @staticmethod
    def _artifact_entry(name: str, path: Path, run_id: str | None = None) -> dict[str, Any]:
        value: dict[str, Any] = {
            "name": name,
            "size_bytes": path.stat().st_size,
            "sha256": WorkerStorage._sha256(path),
        }
        if run_id:
            value["run_id"] = run_id
        return value

    @staticmethod
    def _sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
        return digest.hexdigest()

    def _ensure_legacy_run(self, record: WorkerTaskRecord) -> None:
        runs_root = self.task_dir(record.task_id) / "runs"
        if runs_root.is_dir() and any(runs_root.iterdir()):
            return
        run_id = record.current_run_id or record.task_id
        run = WorkerRunRecord(
            run_id=run_id,
            task_id=record.task_id,
            run_number=1,
            prompt=record.prompt,
            effective_prompt=record.prompt,
            timeout_seconds=record.timeout_seconds,
            status=record.status,
            created_at=record.created_at,
            started_at=record.started_at,
            finished_at=record.finished_at,
            exit_code=record.exit_code,
            final_response=record.final_response,
            error_summary=record.error_summary,
            changed_files=record.changed_files,
            git_diff_stat=record.git_diff_stat,
            patch_truncated=record.patch_truncated,
            codex_thread_id=record.codex_thread_id,
            test_summary=record.test_summary,
            event_count=record.last_event_seq,
        )
        self.create_run(record.task_id, run)
        legacy_events = self.task_dir(record.task_id) / "events.jsonl"
        target = self.run_dir(record.task_id, run_id) / "events.jsonl"
        if legacy_events.is_file():
            lines = []
            for index, line in enumerate(legacy_events.read_text(encoding="utf-8").splitlines(), 1):
                event = WorkerEvent.model_validate_json(line).model_copy(
                    update={"run_id": run_id, "run_number": 1, "run_event_seq": index}
                )
                lines.append(event.model_dump_json())
            target.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
            target.chmod(0o600)
        self.update(
            record.task_id,
            current_run_id=run_id,
            latest_run_number=1,
            repo_available=(self.task_dir(record.task_id) / "repo" / ".git").is_dir(),
            retention_deadline=record.retention_deadline or record.created_at + 7_776_000,
        )

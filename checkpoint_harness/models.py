from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

WorkerMode = Literal["analyze", "workspace"]
WorkerStatus = Literal[
    "created",
    "bundle_ready",
    "queued",
    "waiting_for_slot",
    "starting",
    "running",
    "completed",
    "failed",
    "cancelled",
    "timed_out",
    "policy_violation",
    "interrupted",
    "rolled_back",
]
TERMINAL_STATUSES = {
    "completed",
    "failed",
    "cancelled",
    "timed_out",
    "policy_violation",
    "interrupted",
    "rolled_back",
}


class CreateWorkerTask(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_id: str
    run_id: str | None = None
    prompt: str = Field(min_length=1, max_length=20_000)
    effective_prompt: str = Field(default="", max_length=80_000)
    mode: WorkerMode
    environment_template: Literal["default"] = "default"
    timeout_seconds: int = Field(ge=60, le=3600)
    source_commit: str = Field(pattern=r"^[0-9a-f]{40}$")
    bundle_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    bundle_size: int = Field(gt=0)
    thread_lineage_id: str = Field(default="", max_length=64, pattern=r"^[0-9a-f-]*$")
    resource_class: Literal["light", "standard", "heavy"] = "standard"
    project_key: str = Field(default="0" * 64, min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    execution_strategy: Literal["single_run", "staged"] = "single_run"
    stage_number: int = Field(default=1, ge=1, le=3)
    max_stages: int = Field(default=1, ge=1, le=3)


class CreateWorkerRun(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str
    run_number: int = Field(ge=2, le=10_000)
    prompt: str = Field(min_length=1, max_length=20_000)
    effective_prompt: str = Field(min_length=1, max_length=80_000)
    timeout_seconds: int = Field(ge=60, le=3600)
    codex_thread_id: str | None = Field(default=None, max_length=200)
    resume_strategy: Literal["codex_resume", "fresh_exec_with_context", "rollback_fresh_exec"] | None = (
        None
    )
    resume_parent_run_id: str | None = Field(default=None, max_length=64)
    thread_lineage_id: str = Field(default="", max_length=64, pattern=r"^[0-9a-f-]*$")
    resource_class: Literal["light", "standard", "heavy"] = "standard"
    project_key: str = Field(default="0" * 64, min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    execution_strategy: Literal["single_run", "staged"] = "single_run"
    stage_number: int = Field(default=1, ge=1, le=10_000)
    max_stages: int = Field(default=1, ge=1, le=3)


class WorkerRunRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str
    task_id: str
    run_number: int
    prompt: str
    effective_prompt: str = ""
    timeout_seconds: int
    status: WorkerStatus = "created"
    created_at: int
    started_at: int | None = None
    finished_at: int | None = None
    exit_code: int | None = None
    pid: int | None = None
    process_group_id: int | None = None
    event_count: int = 0
    final_response: str = ""
    error_summary: str = ""
    waiting_question: str = ""
    changed_files: list[str] = Field(default_factory=list)
    git_diff_stat: str = ""
    run_patch_sha256: str = ""
    cumulative_patch_sha256: str = ""
    patch_truncated: bool = False
    codex_thread_id: str | None = None
    resume_strategy: str = "fresh_exec"
    resume_fallback_reason: str = ""
    start_checkpoint: str = ""
    end_state_hash: str = ""
    test_summary: str = ""
    rolled_back_at: int | None = None
    rollback_reason: str = ""
    resume_parent_run_id: str | None = None
    thread_lineage_id: str = ""
    thread_invalidated_at: int | None = None
    thread_invalidation_reason: str = ""
    resource_class: Literal["light", "standard", "heavy"] = "standard"
    scheduler_weight: int = 1
    queue_position: int | None = None
    queued_at: int | None = None
    slot_acquired_at: int | None = None
    slot_released_at: int | None = None
    scheduler_wait_seconds: int = 0
    execution_strategy: Literal["single_run", "staged"] = "single_run"
    stage_number: int = 1
    max_stages: int = 1
    port_range_start: int | None = None
    port_range_end: int | None = None


class WorkerTaskRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_id: str
    prompt: str
    mode: WorkerMode
    environment_template: str
    timeout_seconds: int
    source_commit: str
    bundle_sha256: str
    bundle_size: int
    status: WorkerStatus = "created"
    created_at: int
    started_at: int | None = None
    finished_at: int | None = None
    exit_code: int | None = None
    pid: int | None = None
    process_group_id: int | None = None
    last_event_seq: int = 0
    final_response: str = ""
    error_summary: str = ""
    changed_files: list[str] = Field(default_factory=list)
    git_diff_stat: str = ""
    patch_truncated: bool = False
    codex_thread_id: str | None = None
    test_summary: str = ""
    current_run_id: str = ""
    latest_run_number: int = 1
    cumulative_patch_sha256: str = ""
    repo_available: bool = False
    continuation_block_reason: str = ""
    retention_deadline: int | None = None
    active_lineage_head_run_id: str | None = None
    current_thread_lineage_id: str = ""
    rollback_requires_fresh: bool = False
    archive_status: str = "live"
    resource_class: Literal["light", "standard", "heavy"] = "standard"
    project_key: str = ""
    execution_strategy: Literal["single_run", "staged"] = "single_run"
    max_stages: int = 1


class ArchivePrepareRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    cumulative_patch_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class ArchiveConfirmRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    confirmation_token: str = Field(min_length=32, max_length=256)
    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    cumulative_patch_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class WorkerEvent(BaseModel):
    timestamp_ns: int = 0
    seq: int
    timestamp: int
    event_type: str
    payload: dict[str, Any]
    run_id: str = ""
    run_number: int = 1
    run_event_seq: int = 0


class CreateWorkerReview(BaseModel):
    model_config = ConfigDict(extra="forbid")
    review_id: str
    task_id: str
    source_commit: str = Field(pattern=r"^[0-9a-f]{40}$")
    bundle_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    bundle_size: int = Field(gt=0)
    patch_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    patch_size: int = Field(gt=0)
    environment_template: Literal["default"] = "default"
    project_key: str = Field(default="0" * 64, min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")


class WorkerReviewRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")
    review_id: str
    task_id: str
    source_commit: str
    bundle_sha256: str
    bundle_size: int
    patch_sha256: str
    patch_size: int
    environment_template: str
    project_key: str = Field(default="0" * 64, min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    status: str = "created"
    created_at: int
    updated_at: int
    tree_hash: str = ""
    test_profile: str = "validation-only"
    test_status: str = "not_started"
    test_exit_code: int | None = None
    test_summary: str = ""
    pid: int | None = None
    process_group_id: int | None = None
    error_summary: str = ""
    last_event_seq: int = 0


class WorkerTestCommand(BaseModel):
    model_config = ConfigDict(extra="forbid")
    arguments: list[str] = Field(min_length=1, max_length=32)


class WorkerReviewTestRequest(BaseModel):
    attempt_id: str = Field(default="", pattern=r"^(?:[0-9a-f]{32})?$")
    model_config = ConfigDict(extra="forbid")
    profile: str = Field(min_length=1, max_length=64)
    timeout_seconds: int = Field(ge=1, le=7200)
    commands: list[WorkerTestCommand] = Field(max_length=10)
    validation_only: bool = False


class TestCommand(BaseModel):
    arguments: list[str]


class TestProfile(BaseModel):
    id: str
    label: str
    timeout_seconds: int
    commands: list[TestCommand]
    validation_only: bool = False

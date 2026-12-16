"""Fields that the context builder needs from the task and run store."""

from dataclasses import dataclass, field


@dataclass
class AgentTask:
    id: str
    prompt: str
    current_cumulative_patch_sha256: str = ""
    test_summary: str = ""
    git_diff_stat: str = ""
    changed_files: list[str] = field(default_factory=list)
    rollback_requires_fresh: bool = False
    patch_truncated: bool = False


@dataclass
class AgentRun:
    task_id: str
    run_number: int
    user_prompt: str
    final_answer: str = ""
    cumulative_patch_sha256: str = ""
    status: str = "completed"
    rolled_back_at: int | None = None
    thread_invalidated_at: int | None = None
    test_summary: str = ""

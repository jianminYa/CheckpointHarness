"""Build the fresh-session input. Budgets count redacted characters, not model tokens."""

import re
from dataclasses import dataclass
from typing import Literal

from checkpoint_harness.history import AgentRun, AgentTask
from checkpoint_harness.redactor import redact_text

Policy = Literal["priority", "state"]
MAX_HISTORY = 5


@dataclass(frozen=True)
class Context:
    text: str
    policy: Policy
    history_count: int
    omitted_answers: int
    truncated: bool

    def metrics(self) -> dict:
        return {
            "policy": self.policy,
            "chars": len(self.text),
            "history_count": self.history_count,
            "omitted_answers": self.omitted_answers,
            "truncated": self.truncated,
        }


def _clip(value: str, size: int) -> str:
    """Keep the beginning and the tail, where test failures often appear."""
    if len(value) <= size:
        return value
    marker = "\n[…已截断…]\n"
    if size < len(marker) + 2:
        return value[:size]
    start = (size - len(marker)) // 2
    end = size - len(marker) - start
    return value[:start] + marker + value[-end:]


_FAILURE = re.compile(r"^\s*(?:FAILED|ERROR|FAIL|AssertionError|Traceback|E\s+assert)\b", re.I)


def _clip_tests(value: str, size: int) -> str:
    if len(value) <= size or size < 100:
        return _clip(value, size)
    # A failing test can be followed by other commands and disappear from both ends.
    failures = [line for line in value.splitlines() if _FAILURE.match(line)]
    if not failures:
        return _clip(value, size)
    prefix = "失败行摘录：\n" + _clip("\n".join(failures), size // 2) + "\n日志摘录：\n"
    return prefix + _clip(value, size - len(prefix))


def assemble_context(
    task: AgentTask,
    runs: list[AgentRun],
    prompt: str,
    run_number: int,
    limit: int,
    *,
    policy: Policy = "state",
) -> Context:
    if policy not in ("priority", "state"):
        raise ValueError("unsupported context policy")
    current = redact_text(prompt)
    if run_number == 1:
        # Initial requests have a separate API limit. Do not duplicate the original prompt.
        return Context(current, policy, 0, 0, False)

    prior = sorted(
        (
            r
            for r in runs
            if r.task_id == task.id
            and r.run_number < run_number
            and r.status not in {"rolled_back", "interrupted"}
            and not r.rolled_back_at
        ),
        key=lambda r: r.run_number,
    )[-MAX_HISTORY:]
    digest = task.current_cumulative_patch_sha256

    def same_version(run: AgentRun) -> bool:
        return bool(digest and not task.patch_truncated and run.cumulative_patch_sha256 == digest)

    header = f"当前 Run: {run_number}。请先核对工作区文件和 git status，历史记录仅供参考。"
    if task.rollback_requires_fresh:
        header += "\n已撤销修改，不得依赖已撤销会话的结论。"
    latest = f"本轮用户补充指导:\n{current}"
    fixed = len(header) + len(latest) + 2
    if fixed > limit:
        raise ValueError("本轮指导超过续跑上下文限制，请缩短本轮指导或提高上下文上限。")

    # A task's summary can still refer to a discarded run after rollback.
    summary = task.test_summary
    if policy == "state":
        if task.rollback_requires_fresh or not prior or not same_version(prior[-1]):
            summary = ""
        else:
            summary = prior[-1].test_summary
    blocks = [
        ("原始任务 Prompt", redact_text(task.prompt), _clip),
        ("最近测试摘要", redact_text(summary) or "无可核实的当前版本测试记录", _clip_tests),
        ("当前累计修改文件", redact_text("\n".join(task.changed_files)) or "无", _clip),
        ("当前累计 diff stat", redact_text(task.git_diff_stat) or "无", _clip),
    ]
    # Reserve space for every current-state field before distributing spare capacity.
    available = max(0, limit - fixed - sum(len(label) + 4 for label, _, _ in blocks))
    sizes = [min(len(value), available // len(blocks)) for _, value, _ in blocks]
    remainder = available - sum(sizes)
    for idx, (_, value, _) in enumerate(blocks):
        extra = min(len(value) - sizes[idx], remainder)
        sizes[idx] += extra
        remainder -= extra

    state = []
    room = limit - fixed
    truncated = False
    for (label, value, clip), size in zip(blocks, sizes):
        section = f"{label}:\n{clip(value, size)}"
        if size and len(section) + 2 <= room:
            state.append(section)
            room -= len(section) + 2
        truncated |= size < len(value)

    history = []
    omitted = 0
    for run in reversed(prior):
        # User constraints can outlive the code revision. Generated reports cannot.
        parts = []
        if run.user_prompt and run.user_prompt != task.prompt:
            parts.append(f"Run {run.run_number} 用户指导:\n{redact_text(run.user_prompt)}")
        if run.final_answer:
            if policy == "state" and (
                not same_version(run)
                or run.thread_invalidated_at
                or task.rollback_requires_fresh
                or run.status not in {"completed", "waiting_for_input", "pending_auto_continue"}
            ):
                omitted += 1
            else:
                answer = redact_text(run.final_answer)
                parts.append(f"Run {run.run_number} 回答摘要:\n{_clip(answer, 4000)}")
                truncated |= len(answer) > 4000
        if not parts:
            continue
        section = "\n".join(parts)
        if room < 64 and len(section) + 2 > room:
            truncated = True
            continue
        truncated |= len(section) + 2 > room
        section = _clip(section, room - 2)
        room -= len(section) + 2
        history.append(section)
    text = "\n\n".join([header, *reversed(history), *state, latest])
    return Context(text, policy, len(history), omitted, truncated)

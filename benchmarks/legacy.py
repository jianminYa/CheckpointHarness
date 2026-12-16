"""Frozen pre-change context builder, for offline and paired comparisons only."""

from checkpoint_harness.history import AgentRun, AgentTask
from checkpoint_harness.redactor import redact_text


def build_effective_prompt(
    task: AgentTask, runs: list[AgentRun], prompt: str, run_number: int, limit: int
) -> str:
    prior = [run for run in runs if run.run_number < run_number and run.status != "rolled_back"][-5:]
    sections = [
        "这是同一个 Agent Task 的后续轮次。当前 Worker 项目副本保留了前面轮次的有效修改。",
        f"原始任务 Prompt:\n{task.prompt}",
        f"当前 Run: {run_number}",
    ]
    if task.rollback_requires_fresh:
        sections.append(
            "上一条有效分支之后有 Run 被撤销。不得依赖已撤销会话中的记忆；必须以当前文件和 git status 为唯一真实状态。"
        )
    for run in prior:
        answer = run.final_answer[:4000] + ("\n[回答已截断]" if len(run.final_answer) > 4000 else "")
        sections.append(
            f"Run {run.run_number} 用户指导:\n{run.user_prompt}\nRun {run.run_number} Codex 回答摘要:\n{answer}"
        )
    sections.extend(
        [
            "当前累计修改文件:\n" + ("\n".join(task.changed_files[:200]) or "无"),
            f"当前累计 diff stat:\n{task.git_diff_stat[:6000] or '无'}",
            f"最近测试摘要:\n{task.test_summary[:6000] or '无'}",
            f"本轮用户补充指导:\n{prompt}",
            "请先检查当前文件和 git status，不要重复已经完成的工作。",
        ]
    )
    value = redact_text("\n\n".join(sections))
    if len(value) > limit:
        keep = max(2000, limit - 80)
        value = value[:keep] + "\n\n[上下文超过服务端限制，后续历史已确定性截断]"
    return value

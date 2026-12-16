"""Shared inputs and policies for paired context comparisons."""

import hashlib
from types import SimpleNamespace

from checkpoint_harness.context import assemble_context

from .legacy import build_effective_prompt as legacy

POLICIES = ("legacy", "priority", "state")


def fixture(goal, notes, evidence, *, limit=10000, rollback=False):
    digest = hashlib.sha256(b"").hexdigest()
    task = SimpleNamespace(
        id="fixture",
        prompt=goal,
        rollback_requires_fresh=rollback,
        changed_files=[],
        git_diff_stat="",
        test_summary=evidence,
        patch_truncated=False,
        current_cumulative_patch_sha256=digest,
    )
    runs = []
    for n, note in enumerate(notes, 1):
        runs.append(
            SimpleNamespace(
                task_id=task.id,
                run_number=n,
                status="completed",
                rolled_back_at=None,
                user_prompt=f"Review candidate {n}. Preserve existing public signatures.",
                final_answer=note,
                thread_invalidated_at=None,
                test_summary=evidence if n == len(notes) else "",
                cumulative_patch_sha256=digest if n == len(notes) else str(n) * 64,
            )
        )
    return task, runs, limit


def render(data, request, policy):
    task, runs, limit = data
    args = (task, runs, request, len(runs) + 1, limit)
    if policy == "legacy":
        return legacy(*args)
    return assemble_context(*args, policy=policy).text

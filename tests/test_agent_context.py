"""Regression tests for the context used by the fallback path."""

import uuid
from dataclasses import replace
from pathlib import Path

import pytest
from test_agent_worker import _completed_initial, _continue, headers, wait_run

from checkpoint_harness.context import assemble_context
from checkpoint_harness.history import AgentRun, AgentTask


@pytest.fixture
def history():
    original = AgentTask(id="task", prompt="original")
    run = AgentRun(task_id=original.id, run_number=1, user_prompt="original")
    task = replace(
        original,
        prompt="export data in UTF-8",
        changed_files=["export.py"],
        git_diff_stat="export.py | 4 +---",
        current_cumulative_patch_sha256="b" * 64,
        test_summary="FAILED test_csv",
    )
    first = replace(
        run,
        status="completed",
        user_prompt="Preserve header",
        final_answer="stale report",
        test_summary="old results",
        cumulative_patch_sha256="a" * 64,
    )
    second = replace(
        first,
        run_number=2,
        user_prompt="Support empty data",
        final_answer="current report",
        test_summary=task.test_summary,
        cumulative_patch_sha256="b" * 64,
    )
    return task, first, second


@pytest.mark.parametrize("limit", [10000, 60000, 79000])
def test_long_history_reserves_current_state(history, limit):
    task, first, second = history
    runs = [
        replace(first, run_number=n, user_prompt="old" * 6000, final_answer="x" * 5000)
        for n in range(1, 5)
    ]
    runs.append(replace(second, run_number=5, user_prompt="a" * 16000))
    latest = "使用分号分隔，保留表头"
    for mode in ["state", "priority"]:
        ctx = assemble_context(task, runs, latest, 6, limit, policy=mode)
        assert len(ctx.text) <= limit and ctx.text.endswith(latest)
        assert ctx.truncated and ctx.history_count <= 5
        assert all(value in ctx.text for value in (task.prompt, task.test_summary, task.git_diff_stat))
        assert "a" * 100 in ctx.text


def test_filter_generated_reports_without_discarding_constraints(history):
    task, first, second = history
    ctx = assemble_context(task, [second, first], "go", 3, 2000)
    assert first.user_prompt in ctx.text and second.final_answer in ctx.text
    assert first.final_answer not in ctx.text and ctx.omitted_answers == 1
    assert ctx.text.index(first.user_prompt) < ctx.text.index(second.user_prompt)
    assert "old results" not in ctx.text and task.test_summary in ctx.text
    priority = assemble_context(task, [first, second], "go", 3, 2000, policy="priority")
    assert first.final_answer in priority.text
    assert not any(t in str(ctx.metrics()) for t in [task.prompt, second.final_answer, task.test_summary])


@pytest.mark.parametrize(
    "change",
    [
        {"current_cumulative_patch_sha256": ""},
        {"current_cumulative_patch_sha256": "c" * 64},
        {"patch_truncated": True},
        {"rollback_requires_fresh": True},
    ],
)
def test_unconfirmed_snapshot_does_not_supply_answers_or_test_results(history, change):
    task, first, second = history
    ctx = assemble_context(replace(task, **change), [first, second], "go", 3, 2000)
    assert task.test_summary not in ctx.text and second.final_answer not in ctx.text
    assert first.user_prompt in ctx.text and "无可核实" in ctx.text


@pytest.mark.parametrize(
    "change",
    [
        {"status": "rolled_back"},
        {"rolled_back_at": 1},
        {"status": "interrupted"},
        {"task_id": "other"},
        {"run_number": 4},
    ],
)
def test_history_excludes_invalid_runs(history, change):
    task, first, second = history
    bad = replace(first, **change)
    ctx = assemble_context(task, [bad, second], "go", 3, 2000)
    assert first.user_prompt not in ctx.text and first.final_answer not in ctx.text


def test_state_clipping_and_redaction(history):
    task, first, second = history
    task = replace(
        task,
        prompt="START" + "A" * 5000 + "END",
        changed_files=["a" * 6000, "last.py"],
        git_diff_stat="git" * 3000,
    )
    second = replace(second, test_summary="Bearer abcdefg" + "\n" + "x" * 6000 + "FAILED test_real")
    ctx = assemble_context(task, [second], "new Bearer abcdefg", 3, 2000)
    assert len(ctx.text) <= 2000 and ctx.truncated and "abcdefg" not in ctx.text
    assert all(key in ctx.text for key in ["START", "END", "last.py", "FAILED test_real", "REDACTED"])
    assert assemble_context(task, [], "raw Bearer abcdefg", 1, 60000).text == "raw Bearer ***REDACTED***"


def test_window_and_latest_only(history):
    task, first, second = history
    runs = [replace(second, run_number=i, user_prompt=f"USER-{i}") for i in range(1, 9)]
    ctx = assemble_context(task, runs, "new", 9, 3000)
    assert ctx.history_count == 5 and "USER-3" not in ctx.text and "USER-4" in ctx.text
    assert ctx.text.count("本轮用户补充指导") == 1
    with pytest.raises(ValueError, match="续跑上下文限制"):
        assemble_context(task, runs, "A" * 10000, 9, 10000)


def test_preserve_middle_failure_when_clipping(history):
    task, first, second = history
    log = "ok\n" * 1500 + "FAILED test_edge_case\n" + "next\n" * 900
    ctx = assemble_context(task, [first, replace(second, test_summary=log)], "go", 3, 2000)
    assert "FAILED test_edge_case" in ctx.text and len(ctx.text) <= 2000


def test_worker_native_and_fallback_receive_different_inputs(
    worker_context, source_bundle, history, tmp_path
):
    settings, _, client = worker_context
    payload, _ = _completed_initial(client, source_bundle)
    tid = payload["task_id"]
    _continue(client, tid, 2, "APPEND_FILE")
    exe = Path(settings.worker_codex_executable)
    capture = tmp_path / "stdin"
    anchor = "prompt = sys.stdin.read()"
    exe.write_text(
        exe.read_text().replace(
            anchor,
            anchor
            + "\n"
            + f"""
log = pathlib.Path({str(capture)!r})
log.with_suffix(".resume" if "resume" in sys.argv else ".fresh").write_text(prompt)
""",
        )
    )
    task, first, second = history
    first = replace(first, user_prompt="old" * 5000)
    latest = "FAIL_RESUME APPEND_FILE 保留表头"
    ctx = assemble_context(task, [first, second], latest, 3, 10000)
    rid = str(uuid.uuid4())
    response = client.post(
        f"/tasks/{tid}/runs",
        headers=headers(),
        json={
            "run_id": rid,
            "run_number": 3,
            "prompt": latest,
            "effective_prompt": ctx.text,
            "timeout_seconds": 60,
            "codex_thread_id": "worker-test-thread",
        },
    )
    assert response.status_code == 201
    assert client.post(f"/tasks/{tid}/runs/{rid}/start", headers=headers(), json={}).status_code == 202
    result = wait_run(client, tid, rid, {"completed", "failed"})
    assert result["status"] == "completed" and result["resume_strategy"] == "fresh_exec_with_context"
    native = capture.with_suffix(".resume").read_text()
    fresh = capture.with_suffix(".fresh").read_text()
    assert latest in native and latest in fresh
    assert task.test_summary not in native and task.test_summary in fresh
    assert first.final_answer not in fresh and second.final_answer in fresh

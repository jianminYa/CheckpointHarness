"""Deterministic retention checks; no API, model, repository or network access."""

import itertools
import json
from statistics import mean

from .bench import POLICIES, fixture, render

REQUEST = "本轮要求：导出 CSV 使用分号分隔，保留第一行表头。"
GOAL = "兼容旧版导出接口。"
CURRENT = "FAILED tests/export.py::test_header"
STALE = "OBSOLETE-CODE-REPORT"
FILE = "src/export.py"


def scenarios():
    for limit, history, log_size, version, position in itertools.product(
        (10000, 30000, 60000),
        (200, 2000, 8000, 10000),
        (50, 4000, 9900),
        ("same", "changed", "rollback"),
        ("head", "middle", "tail"),
    ):
        lines = log_size // 4
        split = {"head": 0, "middle": lines // 2, "tail": lines}[position]
        summary = "log\n" * split + CURRENT + "\n" + "log\n" * (lines - split)
        data = fixture(GOAL, [""] * 5, summary, limit=limit, rollback=version == "rollback")
        task, runs, _ = data
        task.changed_files = [FILE]
        task.git_diff_stat = FILE + " | +2 -1"
        for run in runs:
            run.user_prompt = "旧" * history
            if version == "same":
                run.cumulative_patch_sha256 = task.current_cumulative_patch_sha256
            obsolete = (
                version == "rollback"
                or run.cumulative_patch_sha256 != task.current_cumulative_patch_sha256
            )
            tag = STALE if obsolete else "VALID-CODE-REPORT"
            run.final_answer = tag.ljust(4000, "文")
        if version == "rollback":
            runs[-1].status = "rolled_back"
            runs[-1].rolled_back_at = 1
            task.test_summary = "UNVERIFIED-TEST-SUMMARY"
        yield data, version


def audit():
    results = {}
    samples = list(scenarios())
    for policy in POLICIES:
        rows = []
        for data, version in samples:
            text = render(data, REQUEST, policy)
            assert len(text) <= data[-1]
            rows.append(
                dict(
                    version=version,
                    chars=len(text),
                    latest=REQUEST in text,
                    goal=GOAL in text,
                    files=FILE in text,
                    failed_test=CURRENT in text,
                    stale_answer=STALE in text,
                    unverified_test="UNVERIFIED-TEST-SUMMARY" in text,
                    current_answer="VALID-CODE-REPORT" in text,
                )
            )
        results[policy] = {
            "samples": len(rows),
            "mean_chars": round(mean(row["chars"] for row in rows), 1),
        }
        for metric, eligible in {
            "latest": rows,
            "goal": rows,
            "files": rows,
            "failed_test": [r for r in rows if r["version"] != "rollback"],
            "stale_answer": [r for r in rows if r["version"] != "same"],
            "unverified_test": [r for r in rows if r["version"] == "rollback"],
            "current_answer": [r for r in rows if r["version"] != "rollback"],
        }.items():
            results[policy][metric] = [sum(row[metric] for row in eligible), len(eligible)]
    return results


if __name__ == "__main__":
    print(json.dumps(audit(), indent=2))

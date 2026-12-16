import json
from pathlib import Path

import pytest

from benchmarks.report import summarize
from benchmarks.stress import audit

ROOT = Path(__file__).resolve().parents[1] / "benchmarks"


def test_context_metrics_match_saved_run():
    assert audit() == json.loads((ROOT / "stress.json").read_text())


def test_require_triplets(tmp_path):
    sample = tmp_path / "incomplete.jsonl"
    sample.write_text('{"case":"1","policy":"state"}\n')
    with pytest.raises(ValueError, match="exactly one"):
        list(summarize(sample))


def test_sympy_report_matches_measurements():
    rows = list(summarize(ROOT / "sympy.jsonl"))
    assert [(r["n"], r["tests"], r["complete"], r["tokens"]) for r in rows] == [
        (9, 3, 1, 1275008),
        (9, 2, 0, 1253400),
        (9, 3, 1, 1282878),
    ]
    assert sum(r["budget_hits"] for r in rows) == 25

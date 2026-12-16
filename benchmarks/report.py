"""Summarize paired SymPy runs without making model requests."""

import argparse
import json
from pathlib import Path
from statistics import median


def summarize(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    cases = {r["case"] for r in rows}
    expected = {(c, p) for c in cases for p in ("legacy", "priority", "state")}
    if not cases or {(r["case"], r["policy"]) for r in rows} != expected or len(rows) != len(expected):
        raise ValueError("expected exactly one observation for each case and policy")
    for policy in ("legacy", "priority", "state"):
        entries = [r for r in rows if r["policy"] == policy]
        yield dict(
            policy=policy,
            n=len(entries),
            tests=sum(r["accepted"] for r in entries),
            complete=sum(r["accepted"] and r["rc"] == 0 for r in entries),
            budget_hits=sum(r.get("limit_reached", False) for r in entries),
            chars=sum(r["chars"] for r in entries),
            tokens=sum(r["input"] + r["output"] for r in entries),
            median_seconds=median(r["seconds"] for r in entries),
            commands=sum(r["commands"] for r in entries)
            if all("commands" in r for r in entries)
            else None,
            repeated=sum(r["repeats"] for r in entries) if all("repeats" in r for r in entries) else None,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", type=Path, nargs="+")
    for path in parser.parse_args().files:
        print(path.name)
        for row in summarize(path):
            print(json.dumps(row))

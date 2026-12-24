#!/usr/bin/env python3
"""Print the time between visible changes in the deploy and rollback runs.

    tests/beat.py                    # official runs (tests 1 and 2), every size
    tests/beat.py FILE.csv [...]     # any deploy_rollback.csv, e.g. a dry run

For each step after the first, the beat is the time from the moment the
previous change became visible to the moment this one did:
(T0 + T2 of this step) - (T0 + T2 of the step before). The gap is the time
from the previous change becoming visible to this push (T0).

If the DAG processor picks up a changed file only when it starts its next pass
over all files, the beat stays close to one pass, whatever the gap and the
delivery time. See docs/results.md, "Why a change takes about 70 s at 5,000
DAGs". Times are seconds.
"""
from __future__ import annotations

import csv
import statistics
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
SIZES = [100, 1000, 5000]
MODES = [("gitsync", "GitSync"), ("gitdagbundle", "GitDagBundle")]


def beats(csv_file: Path) -> tuple[list[float], list[float]]:
    """Gaps and beats of one run, in step order. A failed step breaks the chain."""
    gaps, out = [], []
    prev_visible = None
    with csv_file.open() as fh:
        for r in csv.DictReader(fh):
            if r["status"] != "ok":
                prev_visible = None
                continue
            t0 = datetime.fromisoformat(r["t0_utc"]).timestamp()
            visible = t0 + float(r["t2_visible_s"])
            if prev_visible is not None:
                gaps.append(t0 - prev_visible)
                out.append(visible - prev_visible)
            prev_visible = visible
    return gaps, out


def line(label: str, mode: str, csv_file: Path) -> str:
    gaps, b = beats(csv_file)
    if not b:
        return f"| {label} | {mode} | 0 | - | - |"
    return (f"| {label} | {mode} | {len(b)} | {min(gaps):.1f}-{max(gaps):.1f} | "
            f"{min(b):.1f} / {statistics.median(b):.1f} / {max(b):.1f} |")


def official_csv(mode: str, size: int) -> Path:
    dirs = sorted(d for d in RESULTS.glob(f"*-deploy-rollback-{mode}-{size}") if d.is_dir())
    if len(dirs) != 1:
        raise SystemExit(f"expected one official run for deploy-rollback {mode} {size}, found {len(dirs)}")
    return dirs[0] / "deploy_rollback.csv"


def main() -> None:
    print("| Run | Mode | Steps | Gap before push, min-max | Beat min / median / max |")
    print("|---|---|---|---|---|")
    if len(sys.argv) > 1:
        for arg in sys.argv[1:]:
            f = Path(arg)
            print(line(f.parent.name, "", f))
        return
    for size in SIZES:
        for mode, name in MODES:
            print(line(f"{size:,} DAGs", name, official_csv(mode, size)))


if __name__ == "__main__":
    main()

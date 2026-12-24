#!/usr/bin/env python3
"""Print the summary tables of docs/results.md from the official runs.

    tests/summarize.py                  # markdown tables on stdout (plan 1.0)
    tests/summarize.py --airflow-3.4.1  # plan 1.1 reruns, results/airflow-3.4.1/

Reads only results/<run-id>/ (official runs), never results/_dry-run/.
Times are seconds. "median / slowest" follows the reporting rules in
docs/test-plan.md. Run it again after a new official run and compare.
"""
from __future__ import annotations

import argparse
import csv
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
SIZES = [100, 1000, 5000]
MODES = [("gitsync", "GitSync"), ("gitdagbundle", "GitDagBundle")]
# T2 is polled every 0.25 s and T1 every 0.2 s (test plan, "Timer points").
RESOLUTION_S = 0.3


def rows(test: str, mode: str, size: int) -> tuple[str, list[dict]]:
    """CSV rows of the official run for test/mode/size (exactly one folder)."""
    dirs = sorted(d for d in RESULTS.glob(f"*-{test}-{mode}-{size}") if d.is_dir())
    if len(dirs) != 1:
        raise SystemExit(f"expected one official run for {test} {mode} {size}, found {len(dirs)}")
    csv_file = next(dirs[0].glob("*.csv"))
    with csv_file.open() as fh:
        return dirs[0].name, list(csv.DictReader(fh))


def nums(rs: list[dict], key: str) -> list[float]:
    return [float(r[key]) for r in rs if r.get(key) not in (None, "", "-")]


def med(v: list[float]) -> float:
    return statistics.median(v)


def f1(x: float) -> str:
    return f"{x:,.1f}"


def ms(v: list[float]) -> str:
    """median / slowest"""
    return f"{f1(med(v))} / {f1(max(v))}" if v else "-"


def parse_share(v: list[float]) -> str:
    if not v:
        return "-"
    m = med(v)
    return "below resolution" if m < RESOLUTION_S else f1(m)


def statuses(rs: list[dict]) -> str:
    bad = [r["status"] for r in rs if r["status"] != "ok"]
    return f"{len(rs) - len(bad)}/{len(rs)} ok" + (f" ({', '.join(sorted(set(bad)))})" if bad else "")


def sz(n: int) -> str:
    return f"{n:,}"


def table(head: list[str], body: list[list[str]]) -> str:
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(r) + " |" for r in body]
    return "\n".join(out)


def deploy_rollback() -> str:
    body = []
    for size in SIZES:
        for mode, label in MODES:
            _, rs = rows("deploy-rollback", mode, size)
            for test, name in (("1-deploy", "deploy"), ("2-rollback", "rollback")):
                t = [r for r in rs if r["test"] == test]
                body.append([sz(size), label, name, ms(nums(t, "t2_visible_s")),
                             f1(med(nums(t, "t1_delivery_s"))), parse_share(nums(t, "parse_s")),
                             statuses(t)])
    return table(["DAGs", "Mode", "Test", "T2 − T0 median / slowest", "T1 − T0 median",
                  "T2 − T1 median", "Runs"], body)


def baseline() -> str:
    body = []
    for size in SIZES:
        _, rs = rows("baseline", "local", size)
        body.append([sz(size), f1(med(nums(rs, "copy_s"))), ms(nums(rs, "t2_visible_s")), statuses(rs)])
    return table(["DAGs", "Copy median", "T2 − T0 median / slowest", "Runs"], body)


def full_parse() -> str:
    body = []
    for size in SIZES:
        for mode, label in MODES:
            _, rs = rows("full-parse", mode, size)
            body.append([sz(size), label, ms(nums(rs, "parse_from_pod_s")),
                         f1(med(nums(rs, "parse_from_container_s"))),
                         f1(med(nums(rs, "cpu_s"))),
                         f"{med(nums(rs, 'mem_peak_mb')):,.0f} / {max(nums(rs, 'mem_peak_mb')):,.0f}",
                         statuses(rs)])
    return table(["DAGs", "Mode", "From pod start, median / slowest", "From container start, median",
                  "CPU s, median", "Peak memory MB, median / highest", "Runs"], body)


def teams_rows(mode: str, size: int) -> list[str]:
    _, rs = rows("teams", mode, size)
    rounds: dict[str, list[dict]] = {}
    for r in rs:
        rounds.setdefault(r["iteration"], []).append(r)
    all_visible = [max(float(r["visible_after_start_s"]) for r in rr) for rr in rounds.values()
                   if all(r["visible_after_start_s"] for r in rr)]
    retries = [sum(int(r["retries"] or 0) for r in rr) for rr in rounds.values()]
    side = sum(1 for r in rs if "side_effect" in r["status"])
    return [ms(all_visible), ms(nums(rs, "t2_visible_s")), f"{med(retries):.0f} / {max(retries)}",
            statuses(rs), str(side)]


def teams() -> str:
    body = []
    for size in SIZES:
        for mode, label in MODES:
            body.append([sz(size), label] + teams_rows(mode, size))
    return table(["DAGs", "Mode", "All 10 visible after start, median / slowest",
                  "Per team T2 − T0, median / slowest", "Push retries per round, median / most",
                  "Team results", "Rows with an effect on other DAGs"], body)


def teams_10repo() -> str:
    body = []
    for size in SIZES:
        body.append([sz(size), "GitDagBundle, 10 repos"] + teams_rows("gitdagbundle-10repo", size))
    return table(["DAGs", "Mode", "All 10 visible after start, median / slowest",
                  "Per team T2 − T0, median / slowest", "Push retries per round, median / most",
                  "Team results", "Rows with an effect on other DAGs"], body)


def broken_dags() -> str:
    body = []
    for size in SIZES:
        for mode, label in MODES:
            _, rs = rows("broken-dags", mode, size)
            stopped = sum(r["ci_stopped"] == "True" for r in rs)
            other = max(int(r["other_import_errors"] or 0) for r in rs)
            count_changed = sum(r["dags_before"] != r["dags_after"] for r in rs)
            errs = [r for r in rs if r["airflow_import_error"].split(":")[0].endswith(("Error", "Exception"))]
            body.append([sz(size), label, f"{stopped}/{len(rs)}",
                         f"{len(errs)}/{len(rs)}",
                         f"{f1(min(nums(errs, 'seconds_until_effect')))}–{f1(max(nums(errs, 'seconds_until_effect')))}",
                         f"{f1(min(nums(rs, 'fix_delivered_s')))}–{f1(max(nums(rs, 'fix_delivered_s')))}",
                         f"{f1(min(nums(rs, 'recovery_s')))}–{f1(max(nums(rs, 'recovery_s')))}",
                         str(other), str(count_changed), statuses(rs)])
    return table(["DAGs", "Mode", "Stopped by CI", "Shown as import error when pushed past CI",
                  "Push → import error shown", "Fix reaches DAG source", "Push of fix → recovered",
                  "Import errors in other files", "Runs where the DAG count changed", "Runs"], body)


def broken_dags_by_break() -> str:
    _, rs = rows("broken-dags", "gitsync", 1000)
    order = [r["break"] for r in rs]
    seen: dict[str, set[str]] = {b: set() for b in order}
    for size in SIZES:
        for mode, _ in MODES:
            for r in rows("broken-dags", mode, size)[1]:
                a = r["airflow_import_error"]
                seen[r["break"]].add(a.split(":")[0] if a.split(":")[0].endswith(("Error", "Exception"))
                                     else ("DAG loaded, no error" if a.startswith("none") else "no change seen in 180 s"))
    return table(["Break", "What Airflow showed (both modes, all sizes)"],
                 [[b, "; ".join(sorted(seen[b]))] for b in order])


def marker_kind(m: str, old: str, new: str) -> str:
    return "new" if m == new else ("old" if m == old else f"other ({m})")


def code_change() -> str:
    body = []
    for size in SIZES:
        for mode, label in MODES:
            _, rs = rows("code-change", mode, size)
            for r in rs:
                o, n = r["old_marker"], r["new_marker"]
                steps = ", ".join(marker_kind(r[f"step{k}_marker"], o, n) for k in (1, 2, 3))
                body.append([sz(size), label, r["iteration"], steps,
                             marker_kind(r["rerun_step1_marker"], o, n),
                             "yes" if r["run_bundle_version"] else "no",
                             r["new_visible_s"], r["visible_before_step2"], r["run_state"]])
    return table(["DAGs", "Mode", "Run", "Steps 1, 2, 3 used", "Rerun of step 1 used",
                  "Run records a bundle version", "Change visible after (s)",
                  "Visible before step 2", "Run state"], body)


def migrate() -> str:
    body = []
    for size in SIZES:
        _, rs = rows("migrate", "gitsync", size)
        for r in rs:
            body.append([sz(size), r["iteration"], r["helm_s"], r["all_visible_s"] or "not within 900 s",
                         r["import_errors_after"], r["probe_run_state"],
                         f"{r['dag_runs_before']} → {r['dag_runs_after']}", r["reset_s"], r["status"]])
    return table(["DAGs", "Run", "Helm upgrade (s)", "All DAGs in new bundle (s)", "Import errors after",
                  "Run in progress ended", "DAG runs in history before → after", "Switch back (s)",
                  "Status"], body)


def main() -> None:
    global RESULTS, SIZES
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--airflow-3.4.1", dest="v341", action="store_true",
                    help="plan 1.1 reruns: results/airflow-3.4.1/, 5,000 DAGs only")
    if ap.parse_args().v341:
        RESULTS, SIZES = RESULTS / "airflow-3.4.1", [5000]
        parts = [
            ("Tests 1 and 2: deploy and roll back one DAG (Airflow 3.4.1)", deploy_rollback()),
            ("Test 5: code change during a run (Airflow 3.4.1)", code_change()),
            ("Test 7: migration from GitSync to GitDagBundle (Airflow 3.4.1)", migrate()),
        ]
        for title, body in parts:
            print(f"### {title}\n\n{body}\n")
        return
    parts = [
        ("Tests 1 and 2: deploy and roll back one DAG", deploy_rollback()),
        ("Baseline B: copy the file by hand (no Git)", baseline()),
        ("Test 4: 10 teams push at the same time (one shared repository)", teams()),
        ("Test 4 variant: GitDagBundle with 10 repositories (not part of the comparison)", teams_10repo()),
        ("Test 3: broken DAGs, summary", broken_dags()),
        ("Test 3: broken DAGs, by break", broken_dags_by_break()),
        ("Test 5: code change during a run", code_change()),
        ("Test 6: full parse", full_parse()),
        ("Test 7: migration from GitSync to GitDagBundle", migrate()),
    ]
    for title, body in parts:
        print(f"### {title}\n\n{body}\n")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""CI checks for a folder of Airflow 3 DAG files.

    python check_dags.py <dags-folder> [--max-parse-seconds 2] [--json out.json]

Runs inside the same Airflow version as the cluster (in the lab: the
apache/airflow:3.2.2 image; in GitHub Actions: pip install apache-airflow).
Exit code 0 = all checks passed, 1 = at least one file failed.

Checks, per file:
  syntax     the file compiles
  import     Airflow can import it without errors (this also catches
             missing modules, exceptions at import time, task cycles and
             duplicate DAG ids, which Airflow reports as import errors)
  duplicate  no dag_id is defined in more than one file (checked again
             here, so the result does not depend on Airflow's message)
  owner      every DAG has an owner other than Airflow's default "airflow"
  tags       every DAG has at least one tag
  parse_time importing the file takes at most --max-parse-seconds

The checks are deliberately ordinary: the lab measures delivery, not CI.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import defaultdict
from pathlib import Path


def main() -> int:
    ap = argparse.ArgumentParser(description="CI checks for Airflow DAG files")
    ap.add_argument("folder", type=Path)
    ap.add_argument("--max-parse-seconds", type=float, default=2.0)
    ap.add_argument("--json", type=Path, help="also write the result to this file")
    args = ap.parse_args()

    folder = args.folder.resolve()
    files = sorted(p for p in folder.rglob("*.py") if ".git" not in p.parts)
    failures: dict[str, list[str]] = defaultdict(list)

    # syntax (compile in memory: works on read-only checkouts, writes no .pyc)
    sys.dont_write_bytecode = True
    for f in files:
        try:
            compile(f.read_text(encoding="utf-8"), str(f), "exec")
        except SyntaxError as e:
            failures[str(f.relative_to(folder))].append(f"syntax: {e.msg} (line {e.lineno})")

    # import, owner, tags, parse time (one DagBag per file, so each file is
    # judged on its own and its import time is measured alone)
    from airflow.dag_processing.dagbag import DagBag

    defined: dict[str, list[str]] = defaultdict(list)
    started = time.time()
    for f in files:
        rel = str(f.relative_to(folder))
        if any(m.startswith("syntax") for m in failures.get(rel, [])):
            continue
        t = time.perf_counter()
        bag = DagBag(dag_folder=str(f), include_examples=False, safe_mode=False)
        took = time.perf_counter() - t
        for path, err in bag.import_errors.items():
            last = [line for line in str(err).strip().splitlines() if line.strip()][-1:]
            failures[rel].append(f"import: {last[0] if last else err}")
        if took > args.max_parse_seconds:
            failures[rel].append(f"parse_time: {took:.2f}s > {args.max_parse_seconds}s")
        for dag_id, dag in bag.dags.items():
            defined[dag_id].append(rel)
            if not dag.owner or dag.owner == "airflow":
                failures[rel].append(f"owner: DAG {dag_id} has no owner")
            if not dag.tags:
                failures[rel].append(f"tags: DAG {dag_id} has no tags")

    # duplicate dag_id across files
    for dag_id, where in defined.items():
        if len(where) > 1:
            for rel in where:
                others = ", ".join(w for w in where if w != rel)
                failures[rel].append(f"duplicate: dag_id {dag_id} also in {others}")

    result = {
        "files_checked": len(files),
        "files_failed": len(failures),
        "seconds": round(time.time() - started, 2),
        "max_parse_seconds": args.max_parse_seconds,
        "failures": dict(sorted(failures.items())),
    }
    if args.json:
        args.json.write_text(json.dumps(result, indent=2) + "\n")
    for rel, msgs in result["failures"].items():
        for m in msgs:
            print(f"FAIL {rel}: {m}")
    print(f"checked {len(files)} files, {len(failures)} failed, {result['seconds']}s")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())

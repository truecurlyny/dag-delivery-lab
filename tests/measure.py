#!/usr/bin/env python3
"""Run the lab's timed tests and write raw CSV files.

    tests/measure.py deploy-rollback --runs 10      # tests 1 and 2
    tests/measure.py full-parse --runs 10           # test 6
    tests/measure.py code-change --runs 3           # test 5
    tests/measure.py broken-dags [--ci-only]        # test 3
    tests/measure.py teams --runs 10                # test 4 (also the 10-repo variant)
    tests/measure.py migrate --runs 3               # test 7 (starts in gitsync)
    tests/measure.py baseline --runs 10             # baseline B (mode local)
    tests/measure.py env                            # only record the environment

Every invocation creates one folder:

    results/<run-id>/          official runs (needs --official, see below)
    results/_dry-run/<run-id>/ everything else (not committed)

with environment.json (hardware, power, versions, settings) and one CSV per
test. Failed and timed-out iterations stay in the CSV with status != ok.

--official is refused unless the test plan is frozen (git tag plan-v1 exists),
the lab repository has no uncommitted changes, and the Mac is on AC power.

Timer points (docs/test-plan.md):
  T0  `git push` returns (Mac clock)
  T1  the scheduler's DAG source has the new commit
      gitsync: the git-sync link in the DAG processor points to the commit
      gitdagbundle: dag_bundle.version (written by the DAG processor after
      it refreshes the bundle) equals the commit
      gitdagbundle-10repo (test 4 variant): the same, in the row of the
      team's own bundle (team-NN)
  T2  the Airflow REST API returns the DAG with the new marker
All three are taken on the Mac clock, so no clock offset between the Mac and
the VM enters the numbers. Polling resolution: T1 0.2 s, T2 0.25 s.
T1 and T2 are polled at the same time from T0, independently of each other.

Standard library only.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import platform
import queue
import random
import re
import shlex
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PLATFORM = ROOT / "platform"
# Work folder for generated DAGs, team clones and CI output. Thousands of
# files change here, so it must not be inside a synced folder (iCloud
# Desktop/Documents, Dropbox, ...): sync made conflict copies and blocked
# reads in dry runs. Default: ~/.dag-delivery-lab
WORK = Path(os.environ.get("LAB_WORK_DIR", Path.home() / ".dag-delivery-lab"))
DAG_REPO = WORK / "airflow-dags"
MARKER_RE = re.compile(r'^MARKER = "([^"]*)"$', re.M)

T1_POLL_S = 0.2
T2_POLL_S = 0.25
TIMEOUT_S = 600


# ---------------------------------------------------------------- helpers --

def target_dag() -> tuple[str, str]:
    """The DAG that tests 1 and 2 change: the first simple DAG of team-01.
    The generator's random sequence is the same for every size, so this is
    the same DAG at 100, 1,000 and 5,000."""
    files = json.loads((DAG_REPO / "MANIFEST.json").read_text())["files"]
    rel = sorted(f for f in files if f.startswith("teams/team-01/dags/team_01__simple__"))[0]
    return Path(rel).stem, rel


def read_env(path: Path) -> dict[str, str]:
    out = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            out[k] = v
    return out


def sh(cmd: str | list[str], cwd: Path | None = None, check: bool = True) -> str:
    args = shlex.split(cmd) if isinstance(cmd, str) else cmd
    r = subprocess.run(args, cwd=cwd, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed: {r.stderr.strip()}")
    return r.stdout.strip()


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


# ------------------------------------------------------------ Airflow API --

class Airflow:
    def __init__(self, base: str, user: str, password: str):
        self.base = base.rstrip("/")
        self.user, self.password = user, password
        self.token = None

    def _login(self) -> None:
        body = json.dumps({"username": self.user, "password": self.password}).encode()
        req = urllib.request.Request(
            f"{self.base}/auth/token", data=body, method="POST",
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=10) as r:
            self.token = json.load(r)["access_token"]

    def get(self, path: str) -> dict:
        for attempt in (1, 2):
            if not self.token:
                self._login()
            req = urllib.request.Request(
                f"{self.base}{path}", headers={"Authorization": f"Bearer {self.token}"}
            )
            try:
                with urllib.request.urlopen(req, timeout=10) as r:
                    return json.load(r)
            except urllib.error.HTTPError as e:
                if e.code in (401, 403) and attempt == 1:  # token from an api-server that restarted
                    self.token = None
                    continue
                raise
        raise RuntimeError("unreachable")

    def request(self, method: str, path: str, body: dict | None = None, accept: str = "application/json"):
        for attempt in (1, 2):
            if not self.token:
                self._login()
            req = urllib.request.Request(
                f"{self.base}{path}", method=method,
                data=json.dumps(body).encode() if body is not None else None,
                headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json",
                         "Accept": accept},
            )
            try:
                with urllib.request.urlopen(req, timeout=30) as r:
                    raw = r.read().decode()
                    return json.loads(raw) if raw and accept == "application/json" else raw
            except urllib.error.HTTPError as e:
                if e.code in (401, 403) and attempt == 1:  # token from an api-server that restarted
                    self.token = None
                    continue
                raise RuntimeError(f"{method} {path}: {e.code} {e.read().decode()[:300]}") from e
        raise RuntimeError("unreachable")

    def task_instances(self, dag_id: str, run_id: str) -> dict[str, dict]:
        q = urllib.parse.quote(run_id, safe="")
        tis = self.get(f"/api/v2/dags/{dag_id}/dagRuns/{q}/taskInstances")["task_instances"]
        return {t["task_id"]: t for t in tis}

    def task_log(self, dag_id: str, run_id: str, task_id: str, try_number: int) -> str:
        q = urllib.parse.quote(run_id, safe="")
        out = self.request("GET", f"/api/v2/dags/{dag_id}/dagRuns/{q}/taskInstances/{task_id}"
                                  f"/logs/{try_number}?full_content=true")
        return json.dumps(out)

    def dag_description(self, dag_id: str) -> str | None:
        try:
            return self.get(f"/api/v2/dags/{dag_id}").get("description")
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            return None

    def all_dags(self) -> list[dict]:
        dags, offset = [], 0
        while True:
            page = self.get(f"/api/v2/dags?limit=100&offset={offset}")
            dags += page["dags"]
            offset += len(page["dags"])
            if not page["dags"] or offset >= page["total_entries"]:
                return dags


# ----------------------------------------------------------- DAG repo ops --

class DagRepo:
    def __init__(self, path: Path):
        self.path = path

    def git(self, *args: str) -> str:
        return sh(["git", "-C", str(self.path), *args])

    def head(self) -> str:
        return self.git("rev-parse", "HEAD")

    def set_marker(self, rel: str, marker: str) -> None:
        f = self.path / rel
        text, n = MARKER_RE.subn(f'MARKER = "{marker}"', f.read_text())
        if n != 1:
            raise RuntimeError(f"no MARKER line in {rel}")
        f.write_text(text)

    def marker(self, rel: str) -> str:
        m = MARKER_RE.search((self.path / rel).read_text())
        return m.group(1) if m else ""

    def commit(self, message: str) -> str:
        self.git("commit", "-q", "-am", message)
        return self.head()

    def revert_head(self) -> str:
        self.git("revert", "--no-edit", "HEAD")
        return self.head()

    def push(self) -> float:
        """Push and return the Mac time when `git push` returned (T0)."""
        self.git("push", "-q", "origin", "main")
        return time.time()


# ------------------------------------------------------- T1 watchers ------

class StreamWatcher:
    """Runs one long-lived `kubectl exec` loop that prints the current commit
    every T1_POLL_S seconds, and timestamps each new commit on the Mac clock.
    One exec for the whole test, so polling does not pay a new exec each time."""

    def __init__(self, cmd: list[str]):
        self.cmd = cmd
        self.proc = None
        self.seen: dict[str, float] = {}

    def start(self) -> None:
        self.proc = subprocess.Popen(self.cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        assert self.proc and self.proc.stdout
        for line in self.proc.stdout:
            t = time.time()
            commit = line.strip().rsplit("/", 1)[-1]
            if commit and commit not in self.seen:
                self.seen[commit] = t

    def wait_for(self, commit: str, deadline: float) -> float | None:
        while time.time() < deadline:
            if commit in self.seen:
                return self.seen[commit]
            if self.proc and self.proc.poll() is not None:
                self.start()  # exec dropped (e.g. pod restarted); reconnect
            time.sleep(0.05)
        return None

    def first_seen_after(self, commits: list[str], deadline: float) -> float | None:
        """Earliest time any of `commits` was seen (used when later commits
        contain an earlier one, as in test 4)."""
        while time.time() < deadline:
            hits = [self.seen[c] for c in commits if c in self.seen]
            if hits:
                return min(hits)
            if self.proc and self.proc.poll() is not None:
                self.start()
            time.sleep(0.05)
        return None

    def stop(self) -> None:
        if self.proc:
            self.proc.terminate()


BUNDLE_NAME = "lab-dags"
# Test 4 variant: GitDagBundle with one repository and one bundle per team
# (platform/values/mode-gitdagbundle-10repo.yaml). Reported on its own.
TEN_REPO_MODE = "gitdagbundle-10repo"


def make_watcher(mode: str) -> StreamWatcher:
    if mode == "gitsync":
        # The git-sync link in the DAG processor points to .worktrees/<commit>.
        return StreamWatcher([
            "kubectl", "-n", "airflow", "exec", "deploy/airflow-dag-processor",
            "-c", "dag-processor", "--", "sh", "-c",
            f"while :; do readlink /opt/airflow/dags/repo; sleep {T1_POLL_S}; done",
        ])
    if mode == "gitdagbundle":
        # The DAG processor writes the bundle's current commit to dag_bundle.version.
        q = f"select version from dag_bundle where name = '{BUNDLE_NAME}'"
        return StreamWatcher([
            "kubectl", "-n", "airflow", "exec", "postgres-0", "--", "sh", "-c",
            f'while :; do psql -U airflow -d airflow -Atc "{q}"; sleep {T1_POLL_S}; done',
        ])
    if mode == TEN_REPO_MODE:
        # One row per team bundle; each line is "team-NN=<commit>".
        q = ("select name || '=' || coalesce(version, '') from dag_bundle "
             "where name like 'team-%' order by name")
        return StreamWatcher([
            "kubectl", "-n", "airflow", "exec", "postgres-0", "--", "sh", "-c",
            f'while :; do psql -U airflow -d airflow -Atc "{q}"; sleep {T1_POLL_S}; done',
        ])
    raise SystemExit(f"no T1 watcher for mode '{mode}'")


def in_background(fn, *args) -> dict:
    """Run fn(*args) in a thread; the result appears in box['value']."""
    box: dict = {}
    th = threading.Thread(target=lambda: box.__setitem__("value", fn(*args)), daemon=True)
    th.start()
    box["thread"] = th
    return box


def wait_marker(af: Airflow, dag_id: str, marker: str, deadline: float) -> float | None:
    want = f"marker={marker}"
    while time.time() < deadline:
        desc = af.dag_description(dag_id)
        if desc and desc.endswith(want):
            return time.time()
        time.sleep(T2_POLL_S)
    return None


# ---------------------------------------------------------- environment --

def detect_mode() -> str:
    vals = json.loads(sh("helm get values airflow -n airflow -o json"))
    dags = vals.get("dags", {})
    if dags.get("gitSync", {}).get("enabled"):
        return "gitsync"
    if dags.get("persistence", {}).get("enabled"):
        return "local"
    if len(vals.get("dagProcessor", {}).get("dagBundleConfigList") or []) > 1:
        return TEN_REPO_MODE
    return "gitdagbundle"


def power_state() -> dict:
    batt = sh("pmset -g batt", check=False)
    low = re.search(r"lowpowermode\s+(\d)", sh("pmset -g", check=False))
    return {
        "source": "AC" if "AC Power" in batt else "battery",
        "pmset_batt": batt,
        "low_power_mode": low.group(1) if low else None,
    }


def cloud_synced(path: Path) -> str | None:
    """Return the sync provider if `path` or a parent is managed by a macOS
    file provider (iCloud Drive, Dropbox, OneDrive, ...)."""
    for p in [path, *path.parents]:
        r = subprocess.run(["xattr", "-p", "com.apple.file-provider-domain-id", str(p)],
                           capture_output=True, text=True)
        if r.returncode == 0:
            return r.stdout.strip().split("/")[0]
    return None


def environment(af: Airflow, size: int) -> dict:
    manifest = json.loads((DAG_REPO / "MANIFEST.json").read_text())
    plan = (ROOT / "docs" / "test-plan.md").read_text()
    plan_version = re.search(r"^Version:\s*(.+)$", plan, re.M)
    return {
        "recorded_at": now_iso(),
        "host": {
            "model": sh("sysctl -n hw.model", check=False),
            "cpu": sh("sysctl -n machdep.cpu.brand_string", check=False),
            "cores": sh("sysctl -n hw.ncpu", check=False),
            "perf_levels": sh("sysctl -n hw.perflevel0.physicalcpu hw.perflevel1.physicalcpu", check=False),
            "memory_bytes": sh("sysctl -n hw.memsize", check=False),
            "macos": platform.mac_ver()[0],
            "load_avg": sh("sysctl -n vm.loadavg", check=False),
            "power": power_state(),
        },
        "colima": sh("colima list --json", check=False),
        "docker_server": sh("docker version --format {{.Server.Version}}", check=False),
        "kind": sh("kind version", check=False),
        "kubectl_server": sh("kubectl version -o json", check=False),
        "helm": sh("helm version --short", check=False),
        "versions_env": read_env(PLATFORM / "versions.env"),
        "helm_values": json.loads(sh("helm get values airflow -n airflow -o json")),
        "helm_chart": sh("helm list -n airflow -o json"),
        "airflow_version": af.get("/api/v2/version"),
        "pods": sh("kubectl -n airflow get pods -o wide", check=False),
        "lab_repo": {
            "commit": sh(["git", "-C", str(ROOT), "rev-parse", "HEAD"], check=False),
            "dirty": bool(sh(["git", "-C", str(ROOT), "status", "--porcelain"], check=False)),
            "plan_version": plan_version.group(1) if plan_version else None,
            "plan_v1_tag": bool(sh(["git", "-C", str(ROOT), "tag", "-l", "plan-v1"], check=False)),
        },
        "dags": {
            "size": size,
            "generator_version": manifest["generator_version"],
            "seed": manifest["seed"],
            "counts": manifest["counts"],
            "dag_repo_head": DagRepo(DAG_REPO).head(),
        },
        "timer": {"t1_poll_s": T1_POLL_S, "t2_poll_s": T2_POLL_S, "timeout_s": TIMEOUT_S},
        "folders": {
            "lab_repo": str(ROOT), "lab_repo_cloud_sync": cloud_synced(ROOT),
            "work_dir": str(WORK), "work_dir_cloud_sync": cloud_synced(WORK),
        },
    }


def check_official(env: dict) -> list[str]:
    problems = []
    if not env["lab_repo"]["plan_v1_tag"]:
        problems.append("test plan is not frozen (no git tag plan-v1)")
    if env["lab_repo"]["dirty"]:
        problems.append("lab repository has uncommitted changes")
    if env["host"]["power"]["source"] != "AC":
        problems.append("Mac is on battery; connect the charger")
    if env["folders"]["work_dir_cloud_sync"]:
        problems.append(f"work folder {env['folders']['work_dir']} is synced by "
                        f"{env['folders']['work_dir_cloud_sync']}; set LAB_WORK_DIR outside it")
    if env["host"]["power"]["low_power_mode"] not in ("0", None):
        problems.append("Low Power Mode is on")
    return problems


def open_run(args, af: Airflow, test: str) -> tuple[Path, dict, str]:
    mode = detect_mode()
    size = json.loads((DAG_REPO / "MANIFEST.json").read_text())["count"]
    env = environment(af, size)
    env["mode"], env["test"], env["official"] = mode, test, bool(args.official)
    if mode == TEN_REPO_MODE:
        if test != "teams":
            raise SystemExit(f"mode {TEN_REPO_MODE} is only for test 4 (teams)")
        env["dags"]["team_repo_heads"] = {
            d.name: DagRepo(d).head() for d in sorted((WORK / "team-repos").glob("team-*"))}
    if args.official:
        problems = check_official(env)
        if problems:
            raise SystemExit("refusing --official:\n  - " + "\n  - ".join(problems))
    run_id = f"{dt.datetime.now():%Y%m%d-%H%M%S}-{test}-{mode}-{size}"
    base = ROOT / "results" / ("" if args.official else "_dry-run") / run_id
    base.mkdir(parents=True)
    (base / "environment.json").write_text(json.dumps(env, indent=2, default=str) + "\n")
    print(f"run {run_id}  mode={mode} size={size} official={bool(args.official)}  -> {base.relative_to(ROOT)}")
    return base, env, run_id


# ------------------------------------------------------------------ tests --

def test_deploy_rollback(args, af: Airflow) -> None:
    """Test 1 (deploy one changed DAG) and test 2 (roll it back), paired."""
    base, env, run_id = open_run(args, af, "deploy-rollback")
    TARGET_DAG_ID, TARGET_FILE = target_dag()
    env_note = {"target_dag": TARGET_DAG_ID, "pause_s": args.pause,
                "jitter_s": args.jitter, "jitter_seed": args.jitter_seed}
    (base / "target.json").write_text(json.dumps(env_note) + "\n")
    repo = DagRepo(DAG_REPO)
    jitter = random.Random(args.jitter_seed)
    watcher = make_watcher(env["mode"])
    watcher.start()
    fields = ["run_id", "mode", "size", "test", "iteration", "marker", "commit",
              "t0_utc", "t1_delivery_s", "t2_visible_s", "parse_s", "status"]
    out = base / "deploy_rollback.csv"
    with out.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        # Start from a known state: the API shows the marker that is in the repo.
        start_marker = repo.marker(TARGET_FILE)
        if not wait_marker(af, TARGET_DAG_ID, start_marker, time.time() + TIMEOUT_S):
            raise SystemExit(f"API does not show the starting marker '{start_marker}'")

        for i in range(1, args.runs + 1):
            for test, action in (("1-deploy", "deploy"), ("2-rollback", "rollback")):
                if action == "deploy":
                    marker = f"{run_id}-{i}"
                    repo.set_marker(TARGET_FILE, marker)
                    commit = repo.commit(f"lab: deploy marker {marker}")
                else:
                    commit = repo.revert_head()
                    marker = repo.marker(TARGET_FILE)
                t0 = repo.push()
                deadline = t0 + TIMEOUT_S
                t2_box = in_background(wait_marker, af, TARGET_DAG_ID, marker, deadline)
                t1 = watcher.wait_for(commit, deadline)
                t2_box["thread"].join()
                t2 = t2_box.get("value")
                row = {
                    "run_id": run_id, "mode": env["mode"], "size": env["dags"]["size"],
                    "test": test, "iteration": i, "marker": marker, "commit": commit[:12],
                    "t0_utc": dt.datetime.fromtimestamp(t0, dt.timezone.utc).isoformat(timespec="milliseconds"),
                    "t1_delivery_s": f"{t1 - t0:.3f}" if t1 else "",
                    "t2_visible_s": f"{t2 - t0:.3f}" if t2 else "",
                    "parse_s": f"{t2 - t1:.3f}" if (t1 and t2) else "",
                    "status": "ok" if (t1 and t2) else "timeout",
                }
                w.writerow(row)
                fh.flush()
                print(f"  {test:10s} #{i:<2d} delivery={row['t1_delivery_s'] or '-':>8s}s "
                      f"visible={row['t2_visible_s'] or '-':>8s}s  {row['status']}")
                # Random wait, so pushes do not lock onto the same point of
                # the 30 s refresh cycle (a fixed pause would bias the times).
                time.sleep(args.pause + jitter.uniform(0, args.jitter))
    watcher.stop()
    print(f"wrote {out.relative_to(ROOT)}")


PROBE_DAG = "lab_probe"
PROBE_FILE = "teams/team-01/dags/lab_probe.py"
PROBE_LINE = re.compile(r"LAB_PROBE step=(\d) marker=([A-Za-z0-9._-]+)")


def wait_until(fn, deadline: float, every: float = 2.0):
    while time.time() < deadline:
        v = fn()
        if v:
            return v
        time.sleep(every)
    return None


def probe_marker(af: Airflow, run_id: str, task_id: str, try_number: int) -> str:
    found = PROBE_LINE.findall(af.task_log(PROBE_DAG, run_id, task_id, try_number))
    return found[-1][1] if found else ""


def test_code_change(args, af: Airflow) -> None:
    """Test 5: change lab_probe's code while a run is in progress.

    Trigger the probe (3 steps, 120 s each). While step 1 runs, push a new
    marker. After the run, clear and rerun step 1. Each step prints the
    marker it ran with; read them from the task logs."""
    base, env, run_id = open_run(args, af, "code-change")
    repo = DagRepo(DAG_REPO)
    fields = ["run_id", "mode", "size", "test", "iteration", "dag_run_id", "run_bundle_version",
              "old_marker", "new_marker", "new_visible_s", "visible_before_step2",
              "step1_marker", "step2_marker", "step3_marker", "rerun_step1_marker",
              "rerun_bundle_version", "run_state", "status"]
    out = base / "code_change.csv"
    af.request("PATCH", f"/api/v2/dags/{PROBE_DAG}", {"is_paused": False})
    with out.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for i in range(1, args.runs + 1):
            old = repo.marker(PROBE_FILE)
            if not wait_marker(af, PROBE_DAG, old, time.time() + TIMEOUT_S):
                raise SystemExit(f"API does not show the probe's current marker '{old}'")
            dr = af.request("POST", f"/api/v2/dags/{PROBE_DAG}/dagRuns", {"logical_date": None})
            dag_run_id = dr["dag_run_id"]
            q = urllib.parse.quote(dag_run_id, safe="")
            status = "ok"

            # Wait for step 1 to run, then change the code.
            if not wait_until(lambda: af.task_instances(PROBE_DAG, dag_run_id).get("step_1", {}).get("state") == "running",
                              time.time() + 300, 1):
                status = "step_1_never_ran"
            new = f"{run_id}-{i}"
            repo.set_marker(PROBE_FILE, new)
            repo.commit(f"lab: probe marker {new}")
            t0 = repo.push()
            t2 = wait_marker(af, PROBE_DAG, new, t0 + TIMEOUT_S)
            tis = af.task_instances(PROBE_DAG, dag_run_id)
            step2_start = tis.get("step_2", {}).get("start_date")
            visible_before_step2 = bool(t2) and (step2_start is None or parse_ts(step2_start) > t2)

            # Wait for the run to finish.
            final = wait_until(lambda: (lambda st: st if st in ("success", "failed") else None)(
                af.get(f"/api/v2/dags/{PROBE_DAG}/dagRuns/{q}")["state"]), time.time() + 900, 5)
            markers = {t: probe_marker(af, dag_run_id, t, 1) for t in ("step_1", "step_2", "step_3")}

            # Clear and rerun step 1 only.
            af.request("POST", f"/api/v2/dags/{PROBE_DAG}/clearTaskInstances", {
                "dag_run_id": dag_run_id, "task_ids": ["step_1"], "dry_run": False,
                "only_failed": False, "reset_dag_runs": True, "include_downstream": False,
            })
            rerun = wait_until(lambda: (lambda t: t if t.get("try_number", 1) >= 2 and t.get("state") in ("success", "failed") else None)(
                af.task_instances(PROBE_DAG, dag_run_id)["step_1"]), time.time() + 600, 5)
            rerun_marker = probe_marker(af, dag_run_id, "step_1", rerun["try_number"]) if rerun else ""
            dr_after = af.get(f"/api/v2/dags/{PROBE_DAG}/dagRuns/{q}")
            if not (final and rerun and all(markers.values()) and rerun_marker):
                status = status if status != "ok" else "incomplete"

            row = {
                "run_id": run_id, "mode": env["mode"], "size": env["dags"]["size"], "test": "5-code-change",
                "iteration": i, "dag_run_id": dag_run_id, "run_bundle_version": dr.get("bundle_version") or "",
                "old_marker": old, "new_marker": new,
                "new_visible_s": f"{t2 - t0:.3f}" if t2 else "", "visible_before_step2": visible_before_step2,
                "step1_marker": markers["step_1"], "step2_marker": markers["step_2"],
                "step3_marker": markers["step_3"], "rerun_step1_marker": rerun_marker,
                "rerun_bundle_version": dr_after.get("bundle_version") or "",
                "run_state": final or "", "status": status,
            }
            w.writerow(row)
            fh.flush()
            label = lambda m: "old" if m == old else ("new" if m == new else (m or "-"))
            print(f"  code-change #{i} steps=[{label(markers['step_1'])}, {label(markers['step_2'])}, "
                  f"{label(markers['step_3'])}] rerun={label(rerun_marker)} "
                  f"visible_before_step2={visible_before_step2} {status}")
    print(f"wrote {out.relative_to(ROOT)}")


def run_ci(repo_dir: Path) -> dict:
    """Run team-template/ci/check_dags.py on the DAG repository, inside the
    same Airflow image as the cluster."""
    versions = read_env(PLATFORM / "versions.env")
    out_dir = WORK / ".ci"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / "result.json"
    out.unlink(missing_ok=True)
    subprocess.run([
        "docker", "run", "--rm",
        "-v", f"{repo_dir}:/repo:ro",
        "-v", f"{ROOT / 'team-template' / 'ci'}:/ci:ro",
        "-v", f"{out_dir}:/out",
        versions["AIRFLOW_IMAGE"],
        "python", "/ci/check_dags.py", "/repo", "--max-parse-seconds", "2", "--json", "/out/result.json",
    ], capture_output=True, text=True)
    return json.loads(out.read_text())


def _quiet(fn):
    """Call fn; treat API errors (for example during a restart) as 'not yet'."""
    try:
        return fn()
    except Exception:
        return None


def import_errors(af: Airflow) -> list[dict]:
    return af.get("/api/v2/importErrors?limit=100")["import_errors"]


def test_broken_dags(args, af: Airflow) -> None:
    """Test 3: for each break type, run CI, then push the break past CI and
    record its effect on Airflow and the time to recover after it is removed.
    With --ci-only, push only what CI did not stop."""
    sys.path.insert(0, str(Path(__file__).parent))
    from breaks import BREAKS, break_file, render

    base, env, run_id = open_run(args, af, "broken-dags")
    repo = DagRepo(DAG_REPO)
    files = json.loads((DAG_REPO / "MANIFEST.json").read_text())["files"]
    dup_rel = sorted(f for f in files if f.startswith("teams/team-02/dags/team_02__simple__"))[0]
    dup_id = Path(dup_rel).stem
    fields = ["run_id", "mode", "size", "test", "break", "ci_stopped", "ci_messages", "pushed",
              "airflow_import_error", "other_import_errors", "dags_before", "dags_after",
              "duplicate_dag_file_after", "seconds_until_effect", "fix_delivered_s", "recovery_s", "status"]
    out = base / "broken_dags.csv"
    watcher = make_watcher(env["mode"])
    watcher.start()
    with out.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for name in BREAKS:
            rel = break_file(name)
            path = DAG_REPO / rel
            path.write_text(render(name, dup_id))
            ci = run_ci(DAG_REPO)
            msgs = ci["failures"].get(rel, [])
            stopped = bool(msgs)
            row = {"run_id": run_id, "mode": env["mode"], "size": env["dags"]["size"], "test": "3-broken-dags",
                   "break": name, "ci_stopped": stopped, "ci_messages": " | ".join(msgs), "pushed": False,
                   "status": "ok"}
            if stopped and args.ci_only:
                path.unlink()
            else:
                before = len(af.all_dags())
                errs_before = {e.get("filename", "") for e in import_errors(af)}
                repo.git("add", rel)
                commit = repo.commit(f"lab: break {name}")
                t0 = repo.push()
                row["pushed"] = True
                break_id = f"lab_break_{name.split('-')[0]}"

                def effect():
                    errs = [e for e in import_errors(af) if e.get("filename", "").endswith(Path(rel).name)]
                    if errs:
                        return ("import_error", errs[0])
                    try:
                        d = af.get(f"/api/v2/dags/{dup_id if name.startswith('3-') else break_id}")
                        # Only a parse after the push counts: an old record of the same
                        # dag_id from an earlier run must not look like an instant effect.
                        if (d.get("fileloc", "").endswith(Path(rel).name) and not d.get("is_stale")
                                and (parse_ts(d.get("last_parsed_time")) or 0) >= t0 - 2):
                            return ("dag_loaded", d)
                    except RuntimeError:
                        pass
                    except urllib.error.HTTPError:
                        pass
                    return None

                got = wait_until(effect, t0 + 180, 2)
                row["seconds_until_effect"] = f"{time.time() - t0:.1f}" if got else ""
                if got and got[0] == "import_error":
                    lines = [x for x in got[1].get("stack_trace", "").strip().splitlines() if x.strip()]
                    row["airflow_import_error"] = lines[-1][:200] if lines else "yes"
                elif got:
                    row["airflow_import_error"] = "none (DAG loaded)"
                else:
                    row["airflow_import_error"] = "no effect seen in 180 s"
                time.sleep(35)  # one more parse cycle, then count
                row["dags_before"], row["dags_after"] = before, len(af.all_dags())
                row["other_import_errors"] = len([e for e in import_errors(af)
                                                  if not e.get("filename", "").endswith(Path(rel).name)
                                                  and e.get("filename", "") not in errs_before])
                if name.startswith("3-"):
                    row["duplicate_dag_file_after"] = af.get(f"/api/v2/dags/{dup_id}").get("fileloc", "")
                # Undo the break; recovery = no import error for the file, the duplicate id
                # points back to its own file, and a DAG that loaded from the break is gone.
                repo.git("rm", "-q", rel)
                fix = repo.commit(f"lab: remove break {name}")
                r0 = repo.push()
                fix_box = in_background(watcher.wait_for, fix, r0 + 300)

                def recovered():
                    if any(e.get("filename", "").endswith(Path(rel).name) for e in import_errors(af)):
                        return False
                    if name.startswith("3-"):
                        # Both files define the id while the break is there, so its file
                        # switches between them on each parse. Recovered only once the
                        # removal reached the DAG source and the id was parsed from its own
                        # file after that.
                        t_fix = watcher.seen.get(fix)
                        if t_fix is None:
                            return False
                        d = af.get(f"/api/v2/dags/{dup_id}")
                        return (not d.get("fileloc", "").endswith(Path(rel).name)
                                and (parse_ts(d.get("last_parsed_time")) or 0) >= t_fix)
                    return not any(d.get("dag_id") == break_id and not d.get("is_stale") for d in af.all_dags())

                ok = wait_until(lambda: _quiet(recovered), r0 + 300, 2)
                row["recovery_s"] = f"{time.time() - r0:.1f}" if ok else ""
                fix_box["thread"].join()
                t_fix = fix_box.get("value")
                row["fix_delivered_s"] = f"{t_fix - r0:.1f}" if t_fix else ""
                if not ok:
                    row["status"] = "not recovered in 300 s"
            w.writerow(row)
            fh.flush()
            print(f"  {name:26s} ci_stopped={str(stopped):5s} pushed={str(row['pushed']):5s} "
                  f"effect={row.get('seconds_until_effect') or '-'}s other_errors={row.get('other_import_errors', '-')} "
                  f"fix_delivered={row.get('fix_delivered_s') or '-'}s recovery={row.get('recovery_s') or '-'}s "
                  f"airflow={row.get('airflow_import_error') or '-'}")
    watcher.stop()
    print(f"wrote {out.relative_to(ROOT)}")


TEAM_CLONES = WORK / "team-clones"
TEAM_CLONES_10REPO = WORK / "team-clones-10repo"


def team_target(team: str) -> tuple[str, str]:
    files = json.loads((DAG_REPO / "MANIFEST.json").read_text())["files"]
    prefix = f"teams/{team}/dags/{team.replace('-', '_')}__simple__"
    rel = sorted(f for f in files if f.startswith(prefix))[0]
    return Path(rel).stem, rel


def test_teams(args, af: Airflow) -> None:
    """Test 4: 10 teams push one changed DAG each at the same moment.

    Each team has its own clone. All pushes start together (a barrier). A
    push rejected because another team pushed first is rebased and retried;
    retries are counted. Per team: T0 = its successful push returned, T1 =
    first time the DAG source has a commit that contains the team's commit,
    T2 = the API shows the team's marker."""
    base, env, run_id = open_run(args, af, "teams")
    ten_repo = env["mode"] == TEN_REPO_MODE
    remote = sh(["git", "-C", str(DAG_REPO), "remote", "get-url", "origin"])
    teams = [f"team-{n:02d}" for n in range(1, 11)]
    clones = {}
    for t in teams:
        # Variant: each team clones and pushes its own repository, lab/team-NN-dags.
        d = (TEAM_CLONES_10REPO if ten_repo else TEAM_CLONES) / t
        if not (d / ".git").exists():
            d.parent.mkdir(parents=True, exist_ok=True)
            sh(["git", "clone", "-q",
                remote.replace("/airflow-dags.git", f"/{t}-dags.git") if ten_repo else remote, str(d)])
            sh(["git", "-C", str(d), "config", "user.name", t])
            sh(["git", "-C", str(d), "config", "user.email", f"{t}@example.invalid"])
        clones[t] = DagRepo(d)
    targets = {t: team_target(t) for t in teams}
    watcher = make_watcher(env["mode"])
    watcher.start()
    expected_dags = env["dags"]["size"] + 1
    fields = ["run_id", "mode", "size", "test", "iteration", "team", "dag_id", "retries",
              "push_done_after_start_s", "t1_delivery_s", "t2_visible_s", "parse_s",
              "visible_after_start_s", "import_errors_after", "dags_after", "status"]
    out = base / "teams.csv"
    jitter = random.Random(args.jitter_seed)
    with out.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for i in range(1, args.runs + 1):
            for t, c in clones.items():
                c.git("fetch", "-q", "origin")
                c.git("reset", "-q", "--hard", "origin/main")
            barrier = threading.Barrier(len(teams) + 1)
            res: dict[str, dict] = {}

            def team_push(t: str) -> None:
                c = clones[t]
                dag_id, rel = targets[t]
                marker = f"{run_id}-{i}-{t}"
                c.set_marker(rel, marker)
                c.commit(f"lab: {t} marker {marker}")
                barrier.wait()
                retries, ok = 0, False
                while retries <= 20:
                    r = subprocess.run(["git", "-C", str(c.path), "push", "-q", "origin", "main"],
                                       capture_output=True, text=True)
                    if r.returncode == 0:
                        ok = True
                        break
                    retries += 1
                    subprocess.run(["git", "-C", str(c.path), "pull", "-q", "--rebase", "origin", "main"],
                                   capture_output=True, text=True)
                res[t] = {"t0": time.time(), "ok": ok, "retries": retries,
                          "commit": c.head(), "marker": marker, "dag_id": dag_id}

            threads = [threading.Thread(target=team_push, args=(t,)) for t in teams]
            for th in threads:
                th.start()
            barrier.wait()
            start = time.time()
            for th in threads:
                th.join()

            if not ten_repo:
                # Commits on main, newest first: a commit "contains" every older one.
                sync = clones[teams[0]]
                sync.git("fetch", "-q", "origin")
                history = sync.git("rev-list", "origin/main").splitlines()
            boxes = {t: in_background(wait_marker, af, r["dag_id"], r["marker"], r["t0"] + TIMEOUT_S)
                     for t, r in res.items() if r["ok"]}
            t1s = {}
            if ten_repo:
                # Each team's bundle row must show that team's own commit.
                for t, r in res.items():
                    if r["ok"]:
                        t1s[t] = watcher.first_seen_after([f"{t}={r['commit']}"], r["t0"] + TIMEOUT_S)
            else:
                for t, r in res.items():
                    if r["ok"] and r["commit"] in history:
                        k = history.index(r["commit"])
                        t1s[t] = watcher.first_seen_after(history[:k + 1], r["t0"] + TIMEOUT_S)
            for b in boxes.values():
                b["thread"].join()
            errs = len(import_errors(af))
            dags_after = len(af.all_dags())
            for t in teams:
                r = res.get(t, {})
                t0, t1 = r.get("t0"), t1s.get(t)
                t2 = boxes[t].get("value") if t in boxes else None
                status = "ok" if (r.get("ok") and t1 and t2) else ("push_failed" if not r.get("ok") else "timeout")
                if dags_after != expected_dags or errs:
                    status += "+side_effect"
                row = {
                    "run_id": run_id, "mode": env["mode"], "size": env["dags"]["size"], "test": "4-teams",
                    "iteration": i, "team": t, "dag_id": r.get("dag_id", ""), "retries": r.get("retries", ""),
                    "push_done_after_start_s": f"{t0 - start:.3f}" if t0 else "",
                    "t1_delivery_s": f"{t1 - t0:.3f}" if (t0 and t1) else "",
                    "t2_visible_s": f"{t2 - t0:.3f}" if (t0 and t2) else "",
                    "parse_s": f"{t2 - t1:.3f}" if (t1 and t2) else "",
                    "visible_after_start_s": f"{t2 - start:.3f}" if t2 else "",
                    "import_errors_after": errs, "dags_after": dags_after, "status": status,
                }
                w.writerow(row)
            fh.flush()
            vis = [float(x) for x in [ (boxes[t].get("value") or 0) - start for t in boxes] if x > 0]
            print(f"  teams #{i:<2d} retries={sum(r['retries'] for r in res.values())} "
                  f"all visible after {max(vis) if vis else float('nan'):.1f}s "
                  f"(first {min(vis) if vis else float('nan'):.1f}s) dags={dags_after} import_errors={errs}")
            time.sleep(args.pause + jitter.uniform(0, args.jitter))
    watcher.stop()
    # Bring the main working copy up to date with what the teams pushed.
    DagRepo(DAG_REPO).git("fetch", "-q", "origin")
    DagRepo(DAG_REPO).git("reset", "-q", "--hard", "origin/main")
    print(f"wrote {out.relative_to(ROOT)}")


MANUAL_COPY = WORK / "manual-copy"


def dag_processor_pod() -> str:
    pods = json.loads(sh("kubectl -n airflow get pods -l component=dag-processor -o json"))["items"]
    return [p for p in pods if not p["metadata"].get("deletionTimestamp")][0]["metadata"]["name"]


def test_baseline(args, af: Airflow) -> None:
    """Baseline B: no Git. Copy the changed DAG file into the DAG folder with
    `kubectl cp`. T0 = start of the copy; also records when the copy returned.
    The copy is scripted, so this is the fastest a person could do it."""
    base, env, run_id = open_run(args, af, "baseline")
    if env["mode"] != "local":
        raise SystemExit("baseline needs the lab in mode 'local' (platform/up.sh --mode local)")
    pod = dag_processor_pod()
    # Load the same DAG set as the Git modes, once.
    if MANUAL_COPY.exists():
        shutil.rmtree(MANUAL_COPY)
    shutil.copytree(DAG_REPO, MANUAL_COPY, ignore=shutil.ignore_patterns(".git"))
    have = sh(["kubectl", "-n", "airflow", "exec", pod, "-c", "dag-processor", "--", "sh", "-c",
               "find /opt/airflow/dags/teams -name '*.py' 2>/dev/null | wc -l"])
    loaded_at = None
    if int(have or 0) != env["dags"]["size"] + 1:
        loaded_at = time.time()
        tar = subprocess.Popen(["tar", "--no-xattrs", "-C", str(MANUAL_COPY), "-cf", "-", "teams"],
                               stdout=subprocess.PIPE, env={**os.environ, "COPYFILE_DISABLE": "1"})
        subprocess.run(["kubectl", "-n", "airflow", "exec", "-i", pod, "-c", "dag-processor", "--",
                        "sh", "-c", "rm -rf /opt/airflow/dags/teams && tar -C /opt/airflow/dags -xf -"],
                       stdin=tar.stdout, check=True)
        tar.wait()
    tgt_id, tgt_rel = target_dag()
    expected = MANUAL_COPY / tgt_rel
    repo_view = DagRepo(MANUAL_COPY)
    start_marker = repo_view.marker(tgt_rel)
    if not wait_marker(af, tgt_id, start_marker, time.time() + TIMEOUT_S):
        raise SystemExit("API does not show the starting marker; wait for the first full parse")
    if loaded_at:
        # Every copied file is new to the DAG processor: wait until all of them were parsed
        # once, so the first timed copy does not queue behind them.
        print("  waiting for the first full parse of the copied files")
        if not wait_until(lambda: parsed_since(af, loaded_at - 2) >= env["dags"]["size"] + 1,
                          time.time() + TIMEOUT_S, 5):
            raise SystemExit("the copied DAG files were not all parsed in time")
    jitter = random.Random(args.jitter_seed)
    fields = ["run_id", "mode", "size", "test", "iteration", "marker", "copy_s", "t2_visible_s",
              "parse_s", "status"]
    out = base / "baseline.csv"
    with out.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for i in range(1, args.runs + 1):
            marker = f"{run_id}-{i}"
            repo_view.set_marker(tgt_rel, marker)
            t0 = time.time()
            sh(["kubectl", "-n", "airflow", "cp", "-c", "dag-processor", str(expected),
                f"{pod}:/opt/airflow/dags/{tgt_rel}"])
            t1 = time.time()
            t2 = wait_marker(af, tgt_id, marker, t0 + TIMEOUT_S)
            row = {"run_id": run_id, "mode": "local", "size": env["dags"]["size"], "test": "B-baseline",
                   "iteration": i, "marker": marker, "copy_s": f"{t1 - t0:.3f}",
                   "t2_visible_s": f"{t2 - t0:.3f}" if t2 else "",
                   "parse_s": f"{t2 - t1:.3f}" if t2 else "", "status": "ok" if t2 else "timeout"}
            w.writerow(row)
            fh.flush()
            print(f"  baseline #{i:<2d} copy={row['copy_s']}s visible={row['t2_visible_s'] or '-'}s {row['status']}")
            time.sleep(args.pause + jitter.uniform(0, args.jitter))
    print(f"wrote {out.relative_to(ROOT)}")


def helm_upgrade(mode: str) -> None:
    versions = read_env(PLATFORM / "versions.env")
    secrets = read_env(PLATFORM / ".env")
    sh(["helm", "upgrade", "airflow", "apache-airflow/airflow", "--version", versions["AIRFLOW_CHART_VERSION"],
        "-n", "airflow", "-f", str(PLATFORM / "values" / "base.yaml"),
        "-f", str(PLATFORM / "values" / f"mode-{mode}.yaml"),
        "--set", f"createUserJob.defaultUser.username={secrets['AIRFLOW_USER']}",
        "--set", f"createUserJob.defaultUser.password={secrets['AIRFLOW_PASSWORD']}",
        "--timeout", "15m", "--wait"])


def parsed_since(af: Airflow, since: float) -> int:
    """How many DAGs the API shows as parsed at or after `since` (Mac clock)."""
    try:
        dags = af.all_dags()
    except Exception:
        return 0
    return sum(1 for d in dags if (parse_ts(d.get("last_parsed_time")) or 0) >= since)


def all_in_bundle(af: Airflow, bundle: str, expected: int) -> bool:
    try:
        dags = af.all_dags()
    except Exception:
        return False
    return sum(1 for d in dags if d.get("bundle_name") == bundle and not d.get("is_stale")) >= expected


class ApiDowntime:
    """Polls the API once a second in the background; counts seconds without
    an answer."""

    def __init__(self, af: Airflow):
        self.af, self.down, self.stop_flag = af, 0, False
        self.th = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self.stop_flag:
            try:
                self.af.get("/api/v2/version")
            except Exception:
                self.down += 1
            time.sleep(1)

    def __enter__(self):
        self.th.start()
        return self

    def __exit__(self, *exc):
        self.stop_flag = True
        self.th.join()


def test_migrate(args, af: Airflow) -> None:
    """Test 7: switch a running GitSync setup to GitDagBundle with one probe
    run in progress, then switch back for the next iteration."""
    base, env, run_id = open_run(args, af, "migrate")
    if env["mode"] != "gitsync":
        raise SystemExit("migrate starts from mode 'gitsync'")
    expected = env["dags"]["size"] + 1
    steps = "helm upgrade: values/mode-gitsync.yaml -> values/mode-gitdagbundle.yaml (no other change needed)"
    fields = ["run_id", "mode", "size", "test", "iteration", "helm_s", "all_visible_s", "api_unavailable_s",
              "import_errors_after", "probe_run_state", "probe_task_states", "dag_runs_before", "dag_runs_after",
              "reset_s", "steps", "status"]
    out = base / "migrate.csv"
    af.request("PATCH", f"/api/v2/dags/{PROBE_DAG}", {"is_paused": False})
    with out.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for i in range(1, args.runs + 1):
            runs_before = af.get("/api/v2/dags/~/dagRuns?limit=1")["total_entries"]
            dr = af.request("POST", f"/api/v2/dags/{PROBE_DAG}/dagRuns", {"logical_date": None})
            dag_run_id = dr["dag_run_id"]
            q = urllib.parse.quote(dag_run_id, safe="")
            wait_until(lambda: af.task_instances(PROBE_DAG, dag_run_id).get("step_1", {}).get("state") == "running",
                       time.time() + 300, 1)
            with ApiDowntime(af) as down:
                t0 = time.time()
                helm_upgrade("gitdagbundle")
                t_helm = time.time()
                visible = wait_until(lambda: all_in_bundle(af, BUNDLE_NAME, expected), t0 + 900, 2)
                t_vis = time.time() if visible else None
            final = wait_until(lambda: (lambda st: st if st in ("success", "failed") else None)(
                af.get(f"/api/v2/dags/{PROBE_DAG}/dagRuns/{q}")["state"]), time.time() + 900, 5)
            tis = af.task_instances(PROBE_DAG, dag_run_id)
            runs_after = af.get("/api/v2/dags/~/dagRuns?limit=1")["total_entries"]
            errs = len(import_errors(af))
            # Switch back to GitSync for the next iteration (kept in the raw data, not a test result).
            r0 = time.time()
            helm_upgrade("gitsync")
            back = wait_until(lambda: all_in_bundle(af, "dags-folder", expected), r0 + 900, 2)
            row = {
                "run_id": run_id, "mode": "gitsync->gitdagbundle", "size": env["dags"]["size"], "test": "7-migrate",
                "iteration": i, "helm_s": f"{t_helm - t0:.1f}",
                "all_visible_s": f"{t_vis - t0:.1f}" if t_vis else "",
                "api_unavailable_s": down.down, "import_errors_after": errs,
                "probe_run_state": final or "", "probe_task_states": " ".join(
                    f"{k}={v.get('state')}" for k, v in sorted(tis.items())),
                "dag_runs_before": runs_before + 1, "dag_runs_after": runs_after,
                "reset_s": f"{time.time() - r0:.1f}" if back else "", "steps": steps,
                "status": "ok" if (t_vis and back) else "incomplete",
            }
            w.writerow(row)
            fh.flush()
            print(f"  migrate #{i} helm={row['helm_s']}s all_visible={row['all_visible_s'] or '-'}s "
                  f"api_down~{down.down}s probe={final} [{row['probe_task_states']}] "
                  f"runs {runs_before + 1}->{runs_after} errors={errs} {row['status']}")
    print(f"wrote {out.relative_to(ROOT)}")


def cgroup_stats() -> dict:
    """CPU seconds used and peak memory of the DAG processor container since
    it started (cgroup v2), read from inside the container."""
    raw = sh(["kubectl", "-n", "airflow", "exec", "deploy/airflow-dag-processor", "-c", "dag-processor",
              "--", "sh", "-c", "cat /sys/fs/cgroup/cpu.stat; echo peak $(cat /sys/fs/cgroup/memory.peak)"])
    vals = dict(line.split()[:2] for line in raw.splitlines() if len(line.split()) >= 2)
    return {"cpu_s": int(vals["usage_usec"]) / 1e6, "mem_peak_mb": int(vals["peak"]) / 2**20}


def parse_ts(s: str | None) -> float | None:
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else None


def test_full_parse(args, af: Airflow) -> None:
    """Test 6: restart the DAG processor and time one full parse of every DAG.

    End = the latest last_parsed_time once every DAG was parsed after the
    restart. Two start points, both from the cluster clock:
      pod start (main number): includes fetching the DAG files (git-sync
        init container, or the bundle clone inside the processor)
      container start: the DAG processor container only
    CPU and peak memory come from the container's cgroup, which starts at
    zero with the new container."""
    base, env, run_id = open_run(args, af, "full-parse")
    expected = env["dags"]["size"] + 1  # + probe DAG
    fields = ["run_id", "mode", "size", "test", "iteration", "dags_parsed",
              "parse_from_pod_s", "parse_from_container_s", "wall_s",
              "cpu_s", "mem_peak_mb", "status"]
    out = base / "full_parse.csv"
    with out.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for i in range(1, args.runs + 1):
            wall0 = time.time()
            sh("kubectl -n airflow rollout restart deploy/airflow-dag-processor")
            sh("kubectl -n airflow rollout status deploy/airflow-dag-processor --timeout=600s")
            pod = json.loads(sh("kubectl -n airflow get pods -l component=dag-processor -o json"))["items"]
            pod = [p for p in pod if not p["metadata"].get("deletionTimestamp")][0]
            pod_started = parse_ts(pod["status"]["startTime"])
            started = parse_ts(next(c["state"]["running"]["startedAt"] for c in pod["status"]["containerStatuses"]
                                    if c["name"] == "dag-processor"))
            deadline = time.time() + TIMEOUT_S
            status, parsed, last = "timeout", 0, None
            while time.time() < deadline:
                dags = af.all_dags()
                times = [parse_ts(d.get("last_parsed_time")) for d in dags]
                fresh = [t for t in times if t and t >= started]
                parsed = len(fresh)
                if parsed >= expected:
                    last, status = max(fresh), "ok"
                    break
                time.sleep(1)
            stats = cgroup_stats()
            row = {
                "run_id": run_id, "mode": env["mode"], "size": env["dags"]["size"], "test": "6-full-parse",
                "iteration": i, "dags_parsed": parsed,
                "parse_from_pod_s": f"{last - pod_started:.3f}" if last else "",
                "parse_from_container_s": f"{last - started:.3f}" if last else "",
                "wall_s": f"{time.time() - wall0:.3f}",
                "cpu_s": f"{stats['cpu_s']:.2f}", "mem_peak_mb": f"{stats['mem_peak_mb']:.1f}",
                "status": status,
            }
            w.writerow(row)
            fh.flush()
            print(f"  full-parse #{i:<2d} parsed={parsed}/{expected} from_pod={row['parse_from_pod_s'] or '-'}s "
                  f"from_container={row['parse_from_container_s'] or '-'}s "
                  f"cpu={row['cpu_s']}s peak={row['mem_peak_mb']}MB  {status}")
            time.sleep(args.pause)
    print(f"wrote {out.relative_to(ROOT)}")


# -------------------------------------------------------------------- CLI --

def main() -> None:
    ap = argparse.ArgumentParser(description="Run the lab's timed tests.")
    ap.add_argument("test", choices=["deploy-rollback", "full-parse", "code-change", "broken-dags", "teams",
                                       "baseline", "migrate", "env"])
    ap.add_argument("--ci-only", action="store_true",
                    help="test 3: push only the breaks CI did not stop (default: push every break past CI)")
    ap.add_argument("--runs", type=int, default=10)
    ap.add_argument("--pause", type=float, default=5.0, help="minimum seconds between iterations")
    ap.add_argument("--jitter", type=float, default=30.0, help="extra random wait 0..N s (match the refresh interval)")
    ap.add_argument("--jitter-seed", type=int, default=20261222)
    ap.add_argument("--official", action="store_true", help="write to results/ (see module docstring)")
    args = ap.parse_args()

    versions = read_env(PLATFORM / "versions.env")
    secrets = read_env(PLATFORM / ".env")
    af = Airflow(f"http://127.0.0.1:{versions['AIRFLOW_HOST_PORT']}",
                 secrets["AIRFLOW_USER"], secrets["AIRFLOW_PASSWORD"])

    if args.test == "deploy-rollback":
        test_deploy_rollback(args, af)
    elif args.test == "full-parse":
        test_full_parse(args, af)
    elif args.test == "code-change":
        test_code_change(args, af)
    elif args.test == "broken-dags":
        test_broken_dags(args, af)
    elif args.test == "teams":
        test_teams(args, af)
    elif args.test == "baseline":
        test_baseline(args, af)
    elif args.test == "migrate":
        test_migrate(args, af)
    else:
        base, _, _ = open_run(args, af, "env")


if __name__ == "__main__":
    sys.exit(main())

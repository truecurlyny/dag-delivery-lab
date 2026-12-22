#!/usr/bin/env python3
"""Run the lab's timed tests and write raw CSV files.

    tests/measure.py deploy-rollback --runs 10      # tests 1 and 2
    tests/measure.py full-parse --runs 10           # test 6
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
  T2  the Airflow REST API returns the DAG with the new marker
All three are taken on the Mac clock, so no clock offset between the Mac and
the VM enters the numbers. Polling resolution: T1 0.2 s, T2 0.5 s.

Standard library only.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import platform
import queue
import random
import re
import shlex
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PLATFORM = ROOT / "platform"
DAG_REPO = ROOT / "generator" / "out" / "airflow-dags"
MARKER_RE = re.compile(r'^MARKER = "([^"]*)"$', re.M)

T1_POLL_S = 0.2
T2_POLL_S = 0.5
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
                if e.code == 401 and attempt == 1:
                    self.token = None
                    continue
                raise
        raise RuntimeError("unreachable")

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

class GitSyncWatcher:
    """Streams the git-sync link from the DAG processor and timestamps every
    change on the Mac clock. One long-lived kubectl exec, so polling does not
    pay a new exec each time."""

    CMD = [
        "kubectl", "-n", "airflow", "exec", "deploy/airflow-dag-processor",
        "-c", "dag-processor", "--", "sh", "-c",
        f"while :; do readlink /opt/airflow/dags/repo; sleep {T1_POLL_S}; done",
    ]

    def __init__(self):
        self.proc = None
        self.seen: dict[str, float] = {}
        self.q: queue.Queue = queue.Queue()

    def start(self) -> None:
        self.proc = subprocess.Popen(self.CMD, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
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

    def stop(self) -> None:
        if self.proc:
            self.proc.terminate()


def make_watcher(mode: str):
    if mode == "gitsync":
        return GitSyncWatcher()
    raise SystemExit(f"T1 watcher for mode '{mode}' is not written yet")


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
    vals = sh("helm get values airflow -n airflow -o json")
    return "gitsync" if json.loads(vals).get("dags", {}).get("gitSync", {}).get("enabled") else "gitdagbundle"


def power_state() -> dict:
    batt = sh("pmset -g batt", check=False)
    low = re.search(r"lowpowermode\s+(\d)", sh("pmset -g", check=False))
    return {
        "source": "AC" if "AC Power" in batt else "battery",
        "pmset_batt": batt,
        "low_power_mode": low.group(1) if low else None,
    }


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
    }


def check_official(env: dict) -> list[str]:
    problems = []
    if not env["lab_repo"]["plan_v1_tag"]:
        problems.append("test plan is not frozen (no git tag plan-v1)")
    if env["lab_repo"]["dirty"]:
        problems.append("lab repository has uncommitted changes")
    if env["host"]["power"]["source"] != "AC":
        problems.append("Mac is on battery; connect the charger")
    if env["host"]["power"]["low_power_mode"] not in ("0", None):
        problems.append("Low Power Mode is on")
    return problems


def open_run(args, af: Airflow, test: str) -> tuple[Path, dict, str]:
    mode = detect_mode()
    size = json.loads((DAG_REPO / "MANIFEST.json").read_text())["count"]
    env = environment(af, size)
    env["mode"], env["test"], env["official"] = mode, test, bool(args.official)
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
                t1 = watcher.wait_for(commit, deadline)
                t2 = wait_marker(af, TARGET_DAG_ID, marker, deadline)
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
    ap.add_argument("test", choices=["deploy-rollback", "full-parse", "env"])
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
    else:
        base, _, _ = open_run(args, af, "env")


if __name__ == "__main__":
    sys.exit(main())

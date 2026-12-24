# Test plan

Version: 1.1 (frozen with the tag `plan-v1.1`)

This plan is frozen with a git tag (`plan-v1`) before the first measured run.
After the tag, any change is a new version with the reason written below, and
results say which plan version they were run under.

Runs made before the tag are dry runs. They check that the tools work, are
kept out of `results/` (in `results/_dry-run/`, not committed) and are never
reported as results.

## Setup that stays the same in both modes

- Same cluster, Airflow version, Helm chart version and resource limits
  (`platform/versions.env`, `platform/values/base.yaml`).
- Only the DAG delivery mode changes (`platform/values/mode-*.yaml`).
- Same Git refresh interval in both modes: 30 s (GitSync `period` and the
  bundle's `refresh_interval`).
- Same DAG processor settings: `refresh_interval` 30 s,
  `min_file_process_interval` 30 s, `parsing_processes` 2,
  `file_parsing_sort_mode` modified_time.
- Same Git server for both modes: Gitea inside the cluster, so internet
  latency is not part of any number.
- Same DAG layout for the main comparison: one repository, `airflow-dags`,
  with one folder per team (`teams/team-NN/dags/`). See test 4 for the
  separate multi-repository variant.
- Every result folder records hardware, power state, versions, Helm values and
  these settings (`environment.json`).

## Machine conditions for official runs

The measurement script refuses an official run unless the first three hold;
the others are checked by hand and written in the run notes.

- The `plan-v1` tag exists and the lab repository has no uncommitted changes.
  (The script checks `plan-v1`; plan 1.1 is also tagged, `plan-v1.1`.)
- The Mac is on the charger. Low Power Mode is off.
- Same Colima VM for every run: profile `airflow-lab`, 8 CPU, 20 GB RAM.
- Only Finder, the terminal and the editor are open.
- No heavy background work before starting (for example `mediaanalysisd` or
  Spotlight indexing): the load average outside the VM is noted.
- Automatic macOS updates are off until both modes are measured. No macOS,
  Colima, Docker or tool updates between the two modes.
- Runs start with `caffeinate -i`, so the Mac does not sleep.

## Sizes

100, 1,000 and 5,000 generated DAGs, plus one probe DAG (`lab_probe`) used by
test 5. If the machine cannot run a size, the report says so and stops at the
largest size that worked.

## Timer points

All timer points are taken on the Mac clock, so a clock difference between the
Mac and the VM does not enter the numbers.

| Point | Meaning |
|---|---|
| T0 | `git push` to the DAG repository returns |
| T1 | The scheduler's DAG source has the new commit. GitSync: the git-sync link in the DAG processor (`/opt/airflow/dags/repo`) points to the commit. GitDagBundle: the `version` column of the bundle's row in the `dag_bundle` table (`select version from dag_bundle where name = 'lab-dags'`) equals the commit. The DAG processor writes it after it refreshes the bundle and before it parses the changed files. |
| T2 | The Airflow REST API returns the DAG with the new marker in its description |

The deploy time is **T2 − T0**. T1 − T0 (delivery) and T2 − T1 (parsing) are
also reported, so the effect of the refresh interval and the parse interval can
be told apart. CI time is measured separately and not included in T2 − T0.

Polling: T1 every 0.2 s, T2 every 0.25 s, both at the same time from T0. When parsing is faster than the polling, T2 − T1 can be near zero or slightly negative; that is reported as "below resolution", not as a real number. An iteration that does not reach T2
within 600 s is recorded as a timeout and kept.

### Wait between iterations

Each iteration starts after a minimum pause of 5 s plus a random wait of 0 to
30 s (one refresh interval), from a fixed seed that is recorded. A fixed pause
would make every push land at the same point of the 30 s refresh cycle and
bias the delivery time (seen in dry runs).

## Tests

| # | Test | Recorded | Runs |
|---|---|---|---|
| 1 | Deploy one changed DAG | T2 − T0, plus T1 − T0 and T2 − T1 | 10 per mode and size |
| 2 | Roll back that change (revert commit) | Same as test 1, until the API returns the old marker | 10 per mode and size |
| 3 | Push broken DAGs | For each type of break: stopped by CI or not; effect on Airflow if not | Every break type once per mode |
| 4 | 10 teams push at the same time | Per-team deploy time, failures, effect on other teams | 10 per mode and size |
| 5 | Change code while a run is in progress | Which version later tasks and reruns used | 3 per mode, until the answer is clear |
| 6 | Full parse of all DAGs | Total parse time, CPU seconds and peak memory of the DAG processor | 10 per mode and size |
| 7 | Migrate from GitSync to GitDagBundle | Steps, time, what broke, effect on DAGs and runs | 3 per size |
| B | Baseline: copy the same DAG by hand | T2 − T0 with T0 = start of copy | 10 per size |

Tests 1 and 2 run as pairs: deploy, then roll back the same change. The
changed DAG is the first simple DAG of team-01 in the generator's manifest.
The fixed seed makes it the same DAG at every size.

### Test 3: break types

Each break is pushed as one changed file, through the CI checks first:

1. Python syntax error
2. Import of a module that does not exist
3. Duplicate `dag_id` (same id in two files)
4. Missing owner or missing tags
5. Parse time above the limit (slow top-level code)
6. Exception raised at import time
7. A cycle between tasks

Each break goes through two steps, one break at a time:

1. CI: run the checks in `team-template/ci/check_dags.py` on the repository
   with the break. Recorded: did CI stop it, and with which message.
2. Past CI: push the break anyway, as if CI were skipped or missed it. CI
   behaves the same in both modes, so this step is where GitSync and
   GitDagBundle can differ. Recorded: what Airflow shows (an import error for
   that file, or the DAG loaded), seconds from push until Airflow shows it,
   new import errors in other files, the DAG count before and after, and for
   the duplicate `dag_id` which file Airflow uses. Then the break is removed
   with a new push. Recorded: when the removal reached the DAG source (T1 of
   that commit), and the recovery time from that push until the import error
   is gone and a DAG loaded from the break is gone. For the duplicate
   `dag_id`, Airflow switches between the two files on each parse while both
   exist, so it counts as recovered only when the id was parsed from its own
   file after the removal reached the DAG source. Any DAG counts as loaded
   only when it was parsed after the push, so an old record of the same id
   does not count.

`measure.py broken-dags` runs both steps; `--ci-only` skips step 2 (used only
for checking the CI rules).

### Test 4: 10 teams at the same time

Main comparison: all 10 teams push one changed DAG each to the shared
repository at the same moment. Pushes that are rejected because another team
pushed first are retried with a rebase, and the retries are counted. Recorded
per team: T2 − T0, retries, failures, and whether other teams' DAGs were
affected.

Separate variant, reported on its own and not mixed with the main comparison:
GitDagBundle with 10 repositories and 10 bundles (one per team). The Helm
chart supports one git-sync repository, so GitSync has no matching setup.
The variant shows what the bundle layout allows, not a like-for-like
comparison.

### Test 5: code change during a run

1. Trigger `lab_probe` (3 steps, 120 s each; each step prints its marker). 120 s leaves time for the change to arrive and be parsed (up to about 60 s with GitSync at 1,000 DAGs) before step 2 starts; the script records whether it did.
2. While step 1 runs, change the marker and push.
3. Wait until the run ends, then clear and rerun step 1.
4. Read the marker each step printed from the task logs.

Recorded: which marker steps 2 and 3 used, and which marker the rerun used.

### Test 6: full parse

The DAG processor is restarted. Two times are recorded, both from the
cluster clock:

- **From pod start** (main number): pod start until every DAG has a
  `last_parsed_time` after the restart. This includes getting the DAG files:
  the git-sync init container for GitSync, and the bundle clone for
  GitDagBundle.
- **From container start**: the same end point, from the start of the DAG
  processor container.

The main number uses pod start because the two modes fetch the files at
different moments (GitSync before the container starts, GitDagBundle inside
it). Timing from container start alone would favour GitSync.

CPU seconds and peak memory come from the DAG processor container's cgroup,
which starts at zero with the new container.

### Test 7: migration

Starting from the GitSync setup with DAGs loaded and one DAG run in progress:

1. Switch the Helm values from `mode-gitsync.yaml` to `mode-gitdagbundle.yaml`
   and upgrade the release.
2. Record every step needed (values changes, connections, images), the time
   until all DAGs are visible again, import errors, and what happened to the
   run in progress and to DAG run history.

Done 3 times per size. Known problems reported by others (Helm chart settings,
images without the Git provider) are checked and written down.

### Baseline B: by hand

A third setup without Git: a plain DAG folder (LocalDagBundle). The changed
file is copied into the DAG processor's folder with `kubectl cp`. T0 is the
start of the copy; T2 as above. Used only to judge any "faster than by hand"
claim.

### Expected results stated in advance

- Test 5: GitDagBundle records a bundle version for each DAG run, and GitSync
  does not, so GitDagBundle is expected to keep a run on its original code. The
  test checks this documented behavior.
- Test 6: parsing works the same way once files are on disk, so little
  difference between the modes is expected in the time from container start.
  A large difference would need explaining.

## Reporting rules

- Report the median and the slowest run, not only the best.
- Keep failed runs in the raw data and explain each one.
- Do not drop a test after seeing its results.
- Publish the result whichever mode wins, including "no difference".
- A "faster than manual" claim needs the baseline (test B).
- Dry runs are never reported as results.

## Change log

- 1.1: Rerun on Airflow 3.4.1, the current release. Plan 1.0 used 3.2.2, the
  default of Helm chart 1.22.0, which is still the newest chart. Only the
  Airflow version changes: the image and the chart's `airflowVersion`
  (`platform/versions.env`, `platform/values/base.yaml`). The Git provider and
  the other packages are the ones in the 3.4.1 image. Every other setting, the
  tests, the timer points and the scripts are unchanged. Scope: tests 1-2 and
  5 in both modes and test 7, at 5,000 DAGs only, with the same number of runs
  as in 1.0. Results go to `results/airflow-3.4.1/` and are reported in their
  own section, not mixed with the 1.0 results. Reasons: 3.4.1 is the version
  readers will install, and it fixes the bundle sync bug seen in test 7
  (apache/airflow PR #76188).
- 1.0: Frozen for the official runs (tag `plan-v1`). Changes since 0.2:
  concrete T1 for GitDagBundle (the bundle version in the `dag_bundle`
  table). T1 and T2 polled together from T0, T2 every 0.25 s; a near-zero or
  negative T2 − T1 is reported as "below resolution". Test 3 pushes every
  break past CI and records the effect on other DAGs, fix delivery and
  recovery time (`--ci-only` keeps the CI check alone). Test 5 probe steps
  last 120 s, so the change can arrive before step 2 starts.
- 0.2: Fixed values for the shared settings (30 s refresh and parse intervals,
  2 parsing processes, local Git server, one shared repository). Concrete T1
  for GitSync; all timer points on the Mac clock. Random wait between
  iterations (dry runs showed that a fixed pause biases delivery time).
  Machine conditions for official runs. Test 3 break types. Test 4: shared
  repository as the main comparison, multi-repository GitDagBundle as a
  separate variant. Test 5 procedure. Test 6 timed from pod start, so both
  modes include fetching the files. New test 7 (migration). Baseline B setup.
- 0.1: first draft.

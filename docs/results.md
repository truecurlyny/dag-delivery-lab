# Results

Plan version: 1.0 (tag `plan-v1`). Official runs: 22-23 December 2026.
Plan 1.1 (tag `plan-v1.1`) reran four tests at 5,000 DAGs on Airflow 3.4.1
on 24 December 2026 ([section](#rerun-on-airflow-341-plan-11)).

This page summarizes every official run in [results/](../results/). The
tables are printed by [tests/summarize.py](../tests/summarize.py) from the raw
CSV files, so each number can be checked against them. Dry runs are not used,
except in one marked part of the section on the wait at 5,000 DAGs.

## Short answer

- **Deploy and rollback.** At 100 DAGs the two modes are tied (median 15 s).
  At 1,000 GitDagBundle shows a change in 15 s and GitSync in 36 s. At 5,000
  it is 70 s against 174 s. Both get the commit in about the same time
  (11-19 s, set by the 30 s refresh interval); the difference is how long the
  changed file then waits to be parsed.
- **Against copying the file by hand (baseline B).** At 5,000 DAGs even a file
  copied straight into the DAG folder takes 70 s to show, the same as
  GitDagBundle. That wait comes from the DAG processor working through 5,000
  files, not from Git: a changed file waits for the processor's current pass
  over all files to end ([why](#why-a-change-takes-about-70-s-at-5000-dags)).
  GitSync adds about 104 s on top of it.
- **Runs in progress.** When code changes during a run, GitDagBundle keeps the
  whole run, and a rerun of its tasks, on the code version it started with.
  GitSync switches the next tasks of the same run to the new code. This held
  in all 9 runs per mode.
- **10 teams at once.** Same picture as single deploys: GitDagBundle is about
  2.5 times faster at 1,000 and 5,000 DAGs. With one shared repository about
  43 pushes per round are rejected and retried; one repository per team
  (GitDagBundle only) removes them.
- **Broken DAGs.** Same in both modes: CI stopped all 7 break types, and when
  pushed past CI no break affected any other DAG.
- **Full parse.** Same time and CPU in both modes. GitDagBundle used more peak
  memory at 5,000 DAGs (488 MB against 415 MB).
- **Migration.** Switching from GitSync to GitDagBundle needed only the Helm
  values change. At 5,000 DAGs two of three runs did not finish, because of a
  bug in Airflow 3.2.2 that shows when a bundle is switched off and on again
  ([NOTE.md](../results/20261223-025906-migrate-gitsync-5000/NOTE.md)). The
  bug is fixed in Airflow 3.4.1, where all three runs finished.
- **Airflow 3.4.1.** A rerun at 5,000 DAGs on Airflow 3.4.1 was faster in
  both modes (GitSync 145 s, GitDagBundle 59 s), with the same behavior in
  every test. GitDagBundle stays 2.2-2.5 times faster
  ([section](#rerun-on-airflow-341-plan-11)).

## Setup

- MacBook Pro, Apple M5 (10 cores), 32 GB, macOS 27.3, on AC power.
- Colima VM with 8 CPU and 20 GB, kind (Kubernetes 1.37), Helm chart 1.22.0,
  Airflow 3.2.2 (the chart's default) with LocalExecutor, Postgres 17, Gitea
  inside the cluster. Plan 1.1 used Airflow 3.4.1 with the same setup.
- Same settings in both modes: 30 s Git refresh, DAG processor
  `refresh_interval` 30 s, `min_file_process_interval` 30 s,
  `parsing_processes` 2. Full list in each run's `environment.json`.
- Generated DAGs with a fixed seed: 100, 1,000 and 5,000, plus one probe DAG.

## How to read the tables

- **T0** is when `git push` returns. **T1** is when Airflow's DAG source has
  the new commit. **T2** is when the Airflow API shows the change.
- **T2 − T0** is the deploy time. T1 − T0 is delivery (mostly waiting for the
  next 30 s refresh). T2 − T1 is the time the changed file waits to be parsed.
- Each cell gives the **median / slowest** of the runs, as the plan requires.
- T2 − T1 below 0.3 s is shorter than the polling step and is shown as
  "below resolution".
- All times are in seconds.

## Tests 1 and 2: deploy and roll back one DAG

| DAGs | Mode | Test | T2 − T0 median / slowest | T1 − T0 median | T2 − T1 median | Runs |
|---|---|---|---|---|---|---|
| 100 | GitSync | deploy | 15.0 / 30.1 | 12.5 | 2.5 | 10/10 ok |
| 100 | GitSync | rollback | 18.2 / 31.2 | 15.8 | 2.5 | 10/10 ok |
| 100 | GitDagBundle | deploy | 15.0 / 25.8 | 15.0 | below resolution | 10/10 ok |
| 100 | GitDagBundle | rollback | 16.6 / 23.7 | 16.4 | below resolution | 10/10 ok |
| 1,000 | GitSync | deploy | 36.1 / 50.1 | 14.7 | 20.7 | 10/10 ok |
| 1,000 | GitSync | rollback | 38.9 / 47.3 | 17.1 | 21.6 | 10/10 ok |
| 1,000 | GitDagBundle | deploy | 14.9 / 29.3 | 14.8 | below resolution | 10/10 ok |
| 1,000 | GitDagBundle | rollback | 16.3 / 23.6 | 16.2 | below resolution | 10/10 ok |
| 5,000 | GitSync | deploy | 173.7 / 192.0 | 16.0 | 157.4 | 10/10 ok |
| 5,000 | GitSync | rollback | 178.8 / 189.7 | 14.2 | 168.0 | 10/10 ok |
| 5,000 | GitDagBundle | deploy | 70.0 / 81.4 | 18.5 | 51.6 | 10/10 ok |
| 5,000 | GitDagBundle | rollback | 74.1 / 82.2 | 11.3 | 56.0 | 10/10 ok |

- Delivery (T1 − T0) is about the same in both modes at every size.
- GitSync's parse wait grows with the number of DAGs: 2.5 s, 21 s, 157 s.
  GitDagBundle's is below resolution at 100 and 1,000 and 52-56 s at 5,000.
- At 100 DAGs there is no real difference.

## Baseline B: copy the file by hand (no Git)

| DAGs | Copy median | T2 − T0 median / slowest | Runs |
|---|---|---|---|
| 100 | 0.1 | 1.0 / 1.2 | 10/10 ok |
| 1,000 | 0.1 | 0.4 / 1.2 | 10/10 ok |
| 5,000 | 0.1 | 69.6 / 81.2 | 10/10 ok |

The changed file is copied into the DAG folder with `kubectl cp`; T0 is the
start of the copy.

- At 100 and 1,000 DAGs the change shows in about 1 s, so nearly all of the
  15 s in the Git modes is waiting for the next refresh.
- At 5,000 DAGs a copied file takes 70 s, the same as GitDagBundle (70 s). So
  at that size GitDagBundle adds almost nothing to the processor's own wait.
  GitSync takes 104 s longer than copying by hand.

## Why a change takes about 70 s at 5,000 DAGs

The DAG processor parses files from a queue, newest-modified first
(`file_parsing_sort_mode = modified_time`), and builds a new queue only when
the current one is empty (Airflow 3.2.2, `airflow/dag_processing/manager.py`,
`_run_parsing_loop`). When a bundle gets a new commit, the files still in the
queue are re-sorted, but a changed file that was already parsed in this pass
is not added back. It waits for the next pass, where it is parsed first.
The same queue logic is still in Airflow 3.4.1 (read in the code). On 3.4.1
the pass at 5,000 DAGs was shorter, but the beat shows the same pattern
([rerun](#rerun-on-airflow-341-plan-11)).

- At 100 and 1,000 DAGs a pass is shorter than `min_file_process_interval`
  (30 s), so the queue is often empty and a changed file is picked up within
  about a second. That is why T2 − T1 is below resolution.
- At 5,000 DAGs a pass is longer than that, so a changed file waits for the
  current pass to end.

The official runs show this in the time from one change becoming visible to
the next one becoming visible (the "beat"), printed by
[tests/beat.py](../tests/beat.py):

| DAGs | Mode | Steps | Gap before push, min-max | Beat min / median / max |
|---|---|---|---|---|
| 100 | GitSync | 19 | 6.6-34.9 | 29.0 / 30.3 / 60.5 |
| 100 | GitDagBundle | 19 | 6.6-34.9 | 30.2 / 30.4 / 60.7 |
| 1,000 | GitSync | 19 | 6.6-34.9 | 29.8 / 59.6 / 62.8 |
| 1,000 | GitDagBundle | 19 | 6.6-34.9 | 29.9 / 30.1 / 60.0 |
| 5,000 | GitSync | 19 | 6.6-35.0 | 186.7 / 195.1 / 200.0 |
| 5,000 | GitDagBundle | 19 | 6.6-35.0 | 86.1 / 88.3 / 96.4 |

- At 100 and 1,000 DAGs the beat is 30 s or 60 s: the 30 s Git refresh sets
  the pace.
- At 5,000 DAGs with GitDagBundle each change became visible 86-96 s after the
  previous one, in all 19 steps, however long delivery took. So one pass took
  about 88 s.
- For GitSync at 5,000 DAGs the beat was 187-200 s. A likely reason is that
  git-sync checks out a new copy of the repository for each commit, so every
  file looks changed and the whole set is parsed again. This was not checked
  further.

The test starts each step 5-35 s after the previous change became visible,
which is always early in a pass. So the measured wait at 5,000 DAGs is close
to one pass minus that pause, which is why those results are so steady. A
push at a random moment would wait from 0 to one pass, about half a pass on
average. Both modes were paced the same way, so the comparison holds; the
absolute number depends on the pacing.

**Live check (dry runs, not part of the official results).** On 24 December
2026 the lab was rebuilt at 5,000 DAGs in GitDagBundle mode; data and notes
are in
[results/investigations/20261224-wait-at-5000/](../results/investigations/20261224-wait-at-5000/).
One pass took about 103-108 s that day. With the official pacing, changes
became visible on a 107 s beat (106.7-107.8 s). Before a run with a fixed 60 s pause, the
expected wait was written down as about 107 − 60 ≈ 47 s; the steps with a
previous step took 42.7-47.7 s.

What shortens the wait at that size is anything that shortens a pass: more
parsing processes, more DAG processors, or lighter DAG files. With
GitDagBundle the delivery method adds almost nothing to it.

## Test 4: 10 teams push at the same time

| DAGs | Mode | All 10 visible after start, median / slowest | Per team T2 − T0, median / slowest | Push retries per round, median / most | Team results | Rows with an effect on other DAGs |
|---|---|---|---|---|---|---|
| 100 | GitSync | 16.5 / 34.5 | 9.4 / 31.5 | 42 / 45 | 100/100 ok | 0 |
| 100 | GitDagBundle | 9.8 / 21.5 | 7.6 / 21.1 | 42 / 45 | 100/100 ok | 0 |
| 1,000 | GitSync | 38.6 / 51.8 | 28.7 / 49.5 | 43 / 45 | 100/100 ok | 0 |
| 1,000 | GitDagBundle | 16.0 / 35.4 | 7.3 / 31.1 | 44 / 45 | 100/100 ok | 0 |
| 5,000 | GitSync | 176.0 / 187.0 | 85.6 / 181.6 | 44 / 45 | 100/100 ok | 0 |
| 5,000 | GitDagBundle | 79.6 / 91.7 | 75.8 / 90.7 | 44 / 45 | 100/100 ok | 0 |

- Push retries are the same in both modes: they come from the shared
  repository, not from the delivery mode.
- The time until all 10 teams' changes are visible follows the single-deploy
  results: about 2.5 times faster with GitDagBundle at 1,000 and 5,000.
- No team's change affected another team's DAGs in any round.

### Variant: GitDagBundle with 10 repositories

| DAGs | Mode | All 10 visible after start, median / slowest | Per team T2 − T0, median / slowest | Push retries per round, median / most | Team results | Rows with an effect on other DAGs |
|---|---|---|---|---|---|---|
| 100 | GitDagBundle, 10 repos | 9.7 / 22.0 | 8.8 / 21.5 | 0 / 0 | 100/100 ok | 0 |
| 1,000 | GitDagBundle, 10 repos | 9.4 / 21.0 | 8.3 / 20.4 | 0 / 0 | 100/100 ok | 0 |
| 5,000 | GitDagBundle, 10 repos | 71.0 / 84.6 | 68.7 / 84.0 | 0 / 0 | 100/100 ok | 0 |

One repository and one bundle per team. The Helm chart supports one git-sync
repository, so there is no GitSync version of this setup, and the plan keeps
it out of the comparison.

- No push was rejected: each team pushes to its own repository. All 10 pushes
  finished within about 1 s, against about 5 s with the shared repository.
- At 1,000 DAGs all 10 changes were visible after 9.4 s (median), against
  16.0 s for GitDagBundle with one repository. At 5,000 the gain is small
  (71.0 s against 79.6 s), because the processor's wait sets the pace.
- Airflow refreshed all 10 bundles on the same timer: in each round the 10
  commits reached Airflow within about 0.5 s of each other.

## Test 3: broken DAGs

| DAGs | Mode | Stopped by CI | Shown as import error when pushed past CI | Push → import error shown | Fix reaches DAG source | Push of fix → recovered | Import errors in other files | Runs where the DAG count changed | Runs |
|---|---|---|---|---|---|---|---|---|---|
| 100 | GitSync | 7/7 | 4/7 | 26.4–28.4 | 5.8–15.6 | 16.1–26.3 | 0 | 2 | 7/7 ok |
| 100 | GitDagBundle | 7/7 | 4/7 | 22.2–28.5 | 20.7–26.2 | 22.5–26.6 | 0 | 2 | 7/7 ok |
| 1,000 | GitSync | 7/7 | 4/7 | 24.2–40.3 | 2.2–11.4 | 20.5–30.2 | 0 | 2 | 7/7 ok |
| 1,000 | GitDagBundle | 7/7 | 4/7 | 18.1–24.4 | 19.0–25.6 | 20.7–28.2 | 0 | 2 | 7/7 ok |
| 5,000 | GitSync | 7/7 | 4/7 | 12.4–34.6 | 7.0–14.8 | 22.5–69.1 | 0 | 2 | 7/7 ok |
| 5,000 | GitDagBundle | 7/7 | 4/7 | 4.1–30.5 | 14.3–19.8 | 20.3–26.9 | 0 | 2 | 7/7 ok |

| Break | What Airflow showed (both modes, all sizes) |
|---|---|
| 1-syntax-error | SyntaxError |
| 2-missing-module | ModuleNotFoundError |
| 3-duplicate-dag-id | DAG loaded, no error; no change seen in 180 s |
| 4-missing-owner-and-tags | DAG loaded, no error |
| 5-slow-parse | DAG loaded, no error |
| 6-exception-at-import | RuntimeError |
| 7-task-cycle | AirflowDagCycleException |

- CI stopped every break type in both modes at every size.
- Pushed past CI, four breaks showed as an import error for their own file.
  Missing owner and tags, and slow top-level code, loaded as normal DAGs (the
  DAG count rose by one because each break is a new file).
- A duplicate `dag_id` gave no error in either mode: Airflow kept a DAG with
  that id loaded. Only CI catches it.
- No break caused an import error in any other file, in either mode.
- Fix and recovery times depend on where in the 30 s refresh cycle the fix is
  pushed, and the test pushes it right after the break shows. They stay
  within about one refresh cycle plus parsing in both modes.

## Test 5: code change during a run

| DAGs | Mode | Run | Steps 1, 2, 3 used | Rerun of step 1 used | Run records a bundle version | Change visible after (s) | Visible before step 2 | Run state |
|---|---|---|---|---|---|---|---|---|
| 100 | GitSync | 1 | old, new, new | new | no | 12.724 | True | success |
| 100 | GitSync | 2 | old, new, new | new | no | 5.568 | True | success |
| 100 | GitSync | 3 | old, new, new | new | no | 31.592 | True | success |
| 100 | GitDagBundle | 1 | old, old, old | old | yes | 27.866 | True | success |
| 100 | GitDagBundle | 2 | old, old, old | old | yes | 29.715 | True | success |
| 100 | GitDagBundle | 3 | old, old, old | old | yes | 23.895 | True | success |
| 1,000 | GitSync | 1 | old, new, new | new | no | 27.436 | True | success |
| 1,000 | GitSync | 2 | old, new, new | new | no | 53.977 | True | success |
| 1,000 | GitSync | 3 | old, new, new | new | no | 41.302 | True | success |
| 1,000 | GitDagBundle | 1 | old, old, old | old | yes | 26.382 | True | success |
| 1,000 | GitDagBundle | 2 | old, old, old | old | yes | 23.033 | True | success |
| 1,000 | GitDagBundle | 3 | old, old, old | old | yes | 23.316 | True | success |
| 5,000 | GitSync | 1 | old, new, new | new | no | 212.270 | False | success |
| 5,000 | GitSync | 2 | old, new, new | new | no | 137.717 | False | success |
| 5,000 | GitSync | 3 | old, new, new | new | no | 43.683 | True | success |
| 5,000 | GitDagBundle | 1 | old, old, old | old | yes | 90.092 | True | success |
| 5,000 | GitDagBundle | 2 | old, old, old | old | yes | 74.255 | True | success |
| 5,000 | GitDagBundle | 3 | old, old, old | old | yes | 45.215 | True | success |

The probe DAG has 3 steps of 120 s; the change is pushed while step 1 runs.

- GitDagBundle: every run stayed on the old code, and so did the rerun of
  step 1. Each run records the bundle version it started with. This is the
  documented behavior the plan expected.
- GitSync: steps 2 and 3 of the same run used the new code, and so did the
  rerun. At 5,000 DAGs this happened in runs 1 and 2 even before the API
  showed the change, because tasks read the files from disk.

## Test 6: full parse

| DAGs | Mode | From pod start, median / slowest | From container start, median | CPU s, median | Peak memory MB, median / highest | Runs |
|---|---|---|---|---|---|---|
| 100 | GitSync | 11.3 / 13.0 | 6.3 | 7.3 | 280 / 284 | 10/10 ok |
| 100 | GitDagBundle | 10.1 / 10.8 | 6.9 | 7.6 | 287 / 288 | 10/10 ok |
| 1,000 | GitSync | 32.2 / 38.6 | 26.8 | 42.6 | 317 / 320 | 10/10 ok |
| 1,000 | GitDagBundle | 31.8 / 36.0 | 27.3 | 44.0 | 339 / 342 | 10/10 ok |
| 5,000 | GitSync | 157.0 / 166.1 | 151.2 | 250.1 | 415 / 423 | 10/10 ok |
| 5,000 | GitDagBundle | 159.9 / 162.1 | 155.7 | 257.8 | 488 / 504 | 10/10 ok |

The DAG processor is restarted; the main number runs from pod start, so both
modes include fetching the files.

- Time and CPU are about the same in both modes, as the plan expected.
- GitDagBundle used more peak memory: +7 MB at 100, +22 MB at 1,000 and
  +73 MB (18 %) at 5,000.

## Test 7: migration from GitSync to GitDagBundle

| DAGs | Run | Helm upgrade (s) | All DAGs in new bundle (s) | Import errors after | Run in progress ended | DAG runs in history before → after | Switch back (s) | Status |
|---|---|---|---|---|---|---|---|---|
| 100 | 1 | 23.0 | 25.1 | 0 | success | 4 → 4 | 23.4 | ok |
| 100 | 2 | 23.2 | 23.3 | 0 | success | 5 → 5 | 23.3 | ok |
| 100 | 3 | 22.4 | 24.6 | 0 | success | 6 → 6 | 23.7 | ok |
| 1,000 | 1 | 22.5 | 34.2 | 0 | success | 4 → 4 | 36.9 | ok |
| 1,000 | 2 | 22.5 | 34.2 | 0 | success | 5 → 5 | 101.8 | ok |
| 1,000 | 3 | 23.0 | 37.1 | 0 | success | 6 → 6 | 39.3 | ok |
| 5,000 | 1 | 23.7 | 266.8 | 0 | success | 4 → 4 | 154.4 | ok |
| 5,000 | 2 | 23.1 | not within 900 s | 0 | failed | 5 → 5 | 155.8 | incomplete |
| 5,000 | 3 | 23.2 | not within 900 s | 0 | success | 6 → 6 | 150.0 | incomplete |

- The only change needed was the Helm values (`mode-gitsync.yaml` to
  `mode-gitdagbundle.yaml`). No connection or image change was needed.
- DAG run history was kept in every run.
- The DAG run in progress lost its running task. In 8 of 9 runs, step 1 was
  stopped by the switch, marked failed about 320 s after it started and
  retried, and the retry succeeded (`probe_task_tries.json` in each folder).
  In run 2 at 5,000, step 1 failed after about 20 s and the retry came at
  once, before the DAG was back in the new bundle, so it failed too.
- At 5,000 DAGs, runs 2 and 3 did not get all DAGs back within 900 s. The
  cause is a bug in Airflow 3.2.2: when a Git bundle that was switched off is
  switched on again, the DAG processor does not save it as active, and its
  DAGs keep being marked stale every 60 s. At 100 and 1,000 DAGs a full parse
  is shorter than 60 s, so the bug does not show. Details, evidence and a
  workaround are in
  [NOTE.md](../results/20261223-025906-migrate-gitsync-5000/NOTE.md). The
  bug was already fixed upstream before these runs, in apache/airflow PR
  #76188 (merged 9 November 2026), released in Airflow 3.4.1 (11 December
  2026). Airflow 3.2.x, 3.3.x and 3.4.0 still have it.

## Rerun on Airflow 3.4.1 (plan 1.1)

All results above are from Airflow 3.2.2, the version Helm chart 1.22.0
installs by default. Airflow 3.4.1 fixes the bug found in test 7, so plan 1.1
([change log](test-plan.md)) reran tests 1-2, 5 and 7 at 5,000 DAGs on
Airflow 3.4.1, on 24 December 2026. Only the Airflow image and the chart's
`airflowVersion` changed; the machine, settings, DAGs and tests are the same.
Raw data is in [results/airflow-3.4.1/](../results/airflow-3.4.1/), and the
tables below are printed by `tests/summarize.py --airflow-3.4.1`.

### Deploy and roll back one DAG

| DAGs | Mode | Test | T2 − T0 median / slowest | T1 − T0 median | T2 − T1 median | Runs |
|---|---|---|---|---|---|---|
| 5,000 | GitSync | deploy | 144.8 / 162.9 | 11.6 | 133.3 | 10/10 ok |
| 5,000 | GitSync | rollback | 145.8 / 151.6 | 14.7 | 130.3 | 10/10 ok |
| 5,000 | GitDagBundle | deploy | 58.9 / 82.3 | 9.8 | 45.1 | 10/10 ok |
| 5,000 | GitDagBundle | rollback | 64.8 / 74.5 | 16.0 | 51.2 | 10/10 ok |

| Mode | Test | Airflow 3.2.2 median | Airflow 3.4.1 median | Beat on 3.2.2, median | Beat on 3.4.1, median |
|---|---|---|---|---|---|
| GitSync | deploy | 173.7 | 144.8 | 195.1 | 159.4 |
| GitSync | rollback | 178.8 | 145.8 | | |
| GitDagBundle | deploy | 70.0 | 58.9 | 88.3 | 80.6 |
| GitDagBundle | rollback | 74.1 | 64.8 | | |

The beat (see [the wait at 5,000 DAGs](#why-a-change-takes-about-70-s-at-5000-dags))
is from `tests/beat.py` on the same files. On 3.4.1 it was 157.0-168.8 s for
GitSync and 75.2-81.5 s for GitDagBundle, with the same 6.6-35.0 s pauses.

- Both modes were faster on 3.4.1: GitSync by about 29 s, GitDagBundle by
  about 10 s. Delivery (T1 − T0) did not change; the gain is in the parse
  wait, because one pass over the files took less time (159 s against 195 s
  for GitSync, 81 s against 88 s for GitDagBundle).
- GitDagBundle is still 2.2-2.5 times faster than GitSync at 5,000 DAGs
  (deploy 2.5, rollback 2.2; on 3.2.2 both were 2.4-2.5).
- Each version has one set of 10 runs on a different day, so the size of the
  gain is a likely result, not a proven one. The reason for the shorter pass
  was not investigated.

### Code change during a run

| DAGs | Mode | Run | Steps 1, 2, 3 used | Rerun of step 1 used | Run records a bundle version | Change visible after (s) | Visible before step 2 | Run state |
|---|---|---|---|---|---|---|---|---|
| 5,000 | GitSync | 1 | old, new, new | new | no | 125.618 | False | success |
| 5,000 | GitSync | 2 | old, new, new | new | no | 79.255 | True | success |
| 5,000 | GitSync | 3 | old, new, new | new | no | 50.574 | True | success |
| 5,000 | GitDagBundle | 1 | old, old, old | old | yes | 37.560 | True | success |
| 5,000 | GitDagBundle | 2 | old, old, old | old | yes | 37.667 | True | success |
| 5,000 | GitDagBundle | 3 | old, old, old | old | yes | 29.783 | True | success |

- Same behavior as on 3.2.2 in every run: GitDagBundle keeps a run, and a
  rerun of its tasks, on the version it started with; GitSync switches the
  next tasks of the same run to the new code.
- The change became visible sooner than on 3.2.2 (GitSync 212, 138 and 44 s;
  GitDagBundle 90, 74 and 45 s), in line with the shorter pass.

### Migration from GitSync to GitDagBundle

| DAGs | Run | Helm upgrade (s) | All DAGs in new bundle (s) | Import errors after | Run in progress ended | DAG runs in history before → after | Switch back (s) | Status |
|---|---|---|---|---|---|---|---|---|
| 5,000 | 1 | 31.5 | 137.3 | 0 | success | 4 → 4 | 135.2 | ok |
| 5,000 | 2 | 23.0 | 133.5 | 0 | success | 5 → 5 | 139.3 | ok |
| 5,000 | 3 | 23.7 | 138.4 | 0 | success | 6 → 6 | 141.6 | ok |

- All three runs finished, against one of three on 3.2.2. The bundle that
  was switched off and on again was saved as active each time, so the fix in
  3.4.1 works in this setup.
- All 5,001 DAGs were back in the new bundle after about 135 s, against
  266.8 s in the one complete run on 3.2.2.
- The DAG run in progress still lost its running task, as on 3.2.2: in each
  run step 1 was stopped by the switch, marked failed about 322 s after it
  started, retried at once, and the retry succeeded
  (`probe_task_tries.json`). Steps 2 and 3 then ran normally. Plan for one
  retry of each running task when switching modes.

## Failed and incomplete runs

- No official run crashed or was repeated, in plan 1.0 or in plan 1.1. The
  run scripts kept a crashed attempt as a failed run, but none was needed.
- Test 7 at 5,000 DAGs, runs 2 and 3: "incomplete", kept as recorded and
  explained above.

## Limits

- One machine, one local Kubernetes cluster and a Git server inside it. A
  real cluster with a remote Git server will add network time to delivery.
- The DAGs are generated and simple. Heavier top-level code would make every
  parse wait longer, in both modes.
- The 30 s intervals and 2 parsing processes are the same in both modes, but
  other values will move the numbers. More parsing processes would shorten
  the waits at 5,000 DAGs.
- At 5,000 DAGs the DAG processor's own wait is about as long as GitDagBundle's
  whole deploy time, so that size mainly shows what the processor can do on
  this machine. The wait there also depends on when a push lands in the
  processor's pass, so it depends on the test's pacing (see the section on
  the wait at 5,000 DAGs).

## Reproduce

```bash
platform/up.sh --mode gitsync --count 1000      # or gitdagbundle, gitdagbundle-10repo, local
tests/measure.py deploy-rollback --runs 10
tests/summarize.py                               # the tables on this page
tests/summarize.py --airflow-3.4.1               # the plan 1.1 tables
tests/beat.py                                    # the beat table (wait at 5,000 DAGs)
```

The lab is set to Airflow 3.4.1 since plan 1.1. To rerun plan 1.0 on Airflow
3.2.2, check out its tag first: `git checkout plan-v1`.

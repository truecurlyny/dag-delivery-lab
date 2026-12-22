# Test plan

Version: 0.1 (DRAFT, not yet frozen)

This plan is frozen with a git tag (`plan-v1`) before the first measured run.
After the tag, any change is a new version with the reason written below, and
results say which plan version they were run under.

## Setup that stays the same in both modes

- Same cluster, Airflow version, Helm chart version and resource limits.
- Only the DAG delivery mode changes.
- Same Git refresh interval in both modes (GitSync `period` and the bundle's
  `refresh_interval`).
- Same DAG processor settings (parse interval, number of parsing processes).
- Every result file records hardware, versions and all of these settings.

## Sizes

100, 1,000 and 5,000 generated DAGs. If the machine cannot run a size, the
report says so and stops at the largest size that worked.

## Timer points (proposed, to confirm before freezing)

| Point | Meaning |
|---|---|
| T0 | `git push` to the DAG repository returns |
| T1 | The new file is present in the scheduler's DAG source (file on disk for GitSync, new bundle version for GitDagBundle) |
| T2 | The Airflow REST API returns the new DAG version (checked by a marker value inside the DAG) |

The deploy time is **T2 − T0**. T1 − T0 (delivery) and T2 − T1 (parsing) are
also reported, so the effect of the refresh interval and the parse interval can
be told apart. CI time is measured separately and not included in T2 − T0.

## Tests

| # | Test | Recorded | Runs |
|---|---|---|---|
| 1 | Deploy one changed DAG | T2 − T0, plus T1 − T0 and T2 − T1 | 10 per mode and size |
| 2 | Roll back that change (revert commit) | Time until the API returns the old version | 10 per mode and size |
| 3 | Push broken DAGs | For each type of break: stopped by CI or not; effect on Airflow if not | Every break type once per mode |
| 4 | 10 teams push at the same time | Per-team deploy time, failures, effect on other teams | 10 per mode and size |
| 5 | Change code while a run is in progress | Which version later tasks and reruns used | Until the answer is clear for both modes |
| 6 | Full parse of all DAGs | Total parse time, peak CPU and memory of the DAG processor | 10 per mode and size |
| B | Baseline: copy the same DAG by hand | T2 − T0 with T0 = start of copy | 10 per size |

### Expected results stated in advance

- Test 5: GitDagBundle records a bundle version for each DAG run, and GitSync
  does not, so GitDagBundle is expected to keep a run on its original code. The
  test checks this documented behavior.
- Test 6: parsing works the same way once files are on disk, so little difference
  between the modes is expected. A large difference would need explaining.

## Reporting rules

- Report the median and the slowest run, not only the best.
- Keep failed runs in the raw data and explain each one.
- Do not drop a test after seeing its results.
- Publish the result whichever mode wins, including "no difference".
- A "faster than manual" claim needs the baseline (test B).

## Change log

- 0.1: first draft.

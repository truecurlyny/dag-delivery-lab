# Why a change takes about 70 s at 5,000 DAGs: live check

Date: 24 December 2026. Not an official run: these are dry runs of
`tests/measure.py deploy-rollback` (no `--official`), made to explain a result,
not to measure one. The official results are not changed. The explanation is in
[docs/results.md](../../../docs/results.md), "Why a change takes about 70 s at
5,000 DAGs".

## Setup

Same lab and settings as the official runs (lab commit 982a56b, plan 1.0):
`platform/up.sh --mode gitdagbundle --count 5000`, 2 parsing processes,
`min_file_process_interval` 30 s, `file_parsing_sort_mode` modified_time,
30 s bundle refresh. Each run folder has its own `environment.json`.

## Files

| File | What it is |
|---|---|
| `20261224-105025-deploy-rollback-gitdagbundle-5000/` | official pacing; stopped by hand after 2 steps (on battery) |
| `20261224-105635-deploy-rollback-gitdagbundle-5000/` | official pacing (5 s + 0-30 s random pause), 3 rounds = 6 steps (on AC) |
| `20261224-110645-deploy-rollback-gitdagbundle-5000/` | fixed 60 s pause (`--pause 60 --jitter 0`), 2 rounds = 4 steps (on AC) |
| `parse-samples.csv` | once a second: `dag.last_parsed_time` of the test DAG and two other DAGs, and how many DAGs were parsed in the last 10 s |
| `dag-processor-events.log` | DAG processor log lines about settings, bundle refreshes and new bundle versions |

`tests/beat.py <run>/deploy_rollback.csv` prints the beat of a run.

## Results

| Run | Beats | Gap before push | Beat min / median / max | Visible (T2 − T0), steps 2-6 or 2-4 |
|---|---|---|---|---|
| official pacing | 5 | 10.9-21.6 s | 106.7 / 107.2 / 107.8 s | 86.1-95.8 s |
| fixed 60 s pause | 3 | 60.3 s | 102.9 / 105.5 / 107.9 s | 42.7-47.7 s |

- One pass over all files took about 103-108 s on this day, longer than the
  88 s in the official run on 23 December. The reason was not investigated.
- With the official pacing every change became visible on that beat, whatever
  the delivery time (2.8-28.7 s).
- Before the 60 s run the expected wait was written down as one pass minus the
  pause, about 107 − 60 ≈ 47 s. The 4 steps took 42.7-51.0 s.
- The first step of each run has no previous step, so no beat. In the 105635
  run it showed 4.1 s after delivery (18.1 s in all): the push happened to land
  just before a new pass started. In the 110645 run it took 51.0 s.
- In `parse-samples.csv` the test DAG is parsed once a pass, 103-108 s apart
  (16:05:49, 16:07:36, 16:09:24, 16:11:09, 16:12:52 around the 60 s run), and
  each change became visible at one of these parses. The newest file goes
  first in a new pass (`modified_time` order), so this is the start of a pass.

## Gaps in the record

- 15:37:47-15:44:38 UTC: the Mac slept (the processor logs "Heartbeat
  recovered after 414.16 seconds"). No test was running. The quiet rounds just
  after it are not used.
- About 15:53-15:54 UTC: the cluster was paused (`docker pause`) between the
  first and the second run, and the recorders were stopped. The 105025 run was
  stopped here; its 2 steps are kept for completeness.

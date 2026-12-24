# Test 7 at 5,000 DAGs: why runs 2 and 3 are "incomplete"

Run 1 switched from GitSync to GitDagBundle and all 5,001 DAGs were active in
the new bundle after 266.8 s. In runs 2 and 3 the count never reached 5,001
within the 900 s limit, and in run 2 the probe DAG run failed. Both rows are
kept as recorded (test plan: keep failed runs and explain each one). The
cause is a bug in Airflow 3.2.2, not in the test.

## Cause

1. At startup the DAG processor sets `_AIRFLOW_PROCESS_CONTEXT=server` and
   then calls `DagBundlesManager.sync_bundles_to_db()`. That call should mark
   the configured bundle (`lab-dags`) active and the old one (`dags-folder`)
   inactive.
2. Inside the sync, creating the `GitDagBundle` creates a `GitHook`, which
   looks up the `git_default` connection. In server context the lookup goes
   to `MetastoreBackend.get_connection`, which uses `@provide_session` on the
   same scoped database session and closes it when it returns.
3. The bundle rows the sync had loaded are now detached from the session, so
   the changes made to them afterwards are not saved. The log still says
   "DAG bundle dags-folder is no longer found in config and has been
   disabled", but the `dag_bundle` table does not change.
4. On the first switch the `lab-dags` row does not exist yet. It is created
   as a new row, which is active by default, so run 1 worked. When the lab
   switches back to GitSync, the GitSync DAG processor (no Git connection
   lookup) correctly marks `lab-dags` inactive. On the next switch to
   GitDagBundle the row already exists and stays inactive.
5. Every `parsing_cleanup_interval` (60 s), `deactivate_stale_dags` marks all
   DAGs of an inactive bundle as stale ("Its bundle lab-dags is no longer
   active"). They come back one by one as the processor parses their files.
   At 100 and 1,000 DAGs a full pass takes 11-31 s, under 60 s, so all DAGs
   are back before the next cleanup and the bug does not show in the
   results. At 5,000 a full pass takes about 150 s, so the DAG list never
   becomes complete.

Run 2's probe failure is probably a side effect: step 1 was stopped by the
switch and retried at once, before `lab_probe` was active in the new bundle
(see `probe_task_tries.json`: the retry failed within about 1 s with an empty
log). In runs 1 and 3 the retry came about 5 minutes later, when the DAG was
already back.

## Evidence (practice run, not an official result)

Practice run `20261223-071323-migrate-gitsync-5000` (in `results/_dry-run/`,
not committed), with the `dag` and `dag_bundle` tables recorded every 5 s and
all DAG processor logs saved:

- After each switch, the DAG processor logged the sync, but `dag_bundle` kept
  `lab-dags` inactive and `dags-folder` active.
- The number of active DAGs in `lab-dags` dropped once a minute, for example
  from 1,894 to 56 and from 2,035 to 109, each time with the log line above.
- Calling `sync_bundles_to_db()` in the DAG processor container with
  `_AIRFLOW_PROCESS_CONTEXT=server` logged the change and did not save it.
  The same call without that variable saved it.
- After `lab-dags` was set active, the drops stopped and the count rose
  steadily. On the next switch, with nothing changed by hand, the drops came
  back every 60 s for the whole 900 s and the run ended "incomplete", as in
  the official runs 2 and 3.

## Effect for users

Switching to GitDagBundle, rolling back to GitSync and switching again (or
any second start of a DAG processor that re-enables an existing Git bundle)
can leave the bundle marked inactive. With enough DAGs that a full parse
takes longer than `parsing_cleanup_interval`, DAGs keep disappearing from
the UI and the scheduler.

Workaround: after the switch, run the bundle sync once outside the DAG
processor, for example in the DAG processor container:

```
python -c "from airflow.dag_processing.bundles.manager import DagBundlesManager; DagBundlesManager().sync_bundles_to_db()"
```

Related upstream work on bundles being marked inactive by mistake (a
different trigger): apache/airflow PR #69698 and PR #74372.

## Update, 24 December 2026: fixed upstream

This bug was already fixed in Airflow before these runs: apache/airflow PR
#76188, "Fix Dag bundle sync losing updates when a bundle reads a
connection" (merged 9 November 2026), released in Airflow 3.4.1 (release
notes dated 11 December 2026). The fix creates the bundles and their URL
templates before it loads the `dag_bundle` rows, so the rows stay attached.
Airflow 3.2.x (used in this lab), 3.3.x and 3.4.0 do not have the fix.
PR #69698 and PR #74372, named above, were closed without being merged.

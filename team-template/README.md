# Team repository template

Template for one team's DAG repository, with the CI checks every change must
pass before it is delivered to Airflow.

```
dags/                        the team's DAG files
ci/check_dags.py             the checks (syntax, import, duplicate ids, owner, tags, parse time)
.github/workflows/dag-ci.yml runs the checks on every pull request and push to main
```

Run the checks locally with the same Airflow image the lab uses:

```bash
docker run --rm -v "$PWD":/repo:ro apache/airflow:3.2.2 \
  python /repo/ci/check_dags.py /repo/dags --max-parse-seconds 2
```

In the lab, test 3 runs `ci/check_dags.py` this way against the shared DAG
repository, once for each type of broken DAG (see docs/test-plan.md).

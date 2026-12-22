"""The 7 types of broken DAG used by test 3 (docs/test-plan.md).

Each break is one new file, teams/team-02/dags/lab_break_<n>.py, so removing
the file undoes it. `duplicate_of` is filled in by the caller with an existing
dag_id from the repository.
"""

from __future__ import annotations

HEADER = '''\
from __future__ import annotations

import pendulum

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG
'''

VALID_DAG = '''
with DAG(
    dag_id="{dag_id}",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    default_args={{"owner": "team-02"}},
    tags=["team-02", "break"],
) as dag:
    a = EmptyOperator(task_id="a")
    b = EmptyOperator(task_id="b")
    a >> b
'''

BREAKS: dict[str, dict] = {
    "1-syntax-error": {
        "body": HEADER + "\ndef broken(:\n    pass\n" + VALID_DAG,
    },
    "2-missing-module": {
        "body": HEADER + "import lab_module_that_does_not_exist  # noqa: F401\n" + VALID_DAG,
    },
    "3-duplicate-dag-id": {
        # dag_id is replaced with an existing one by the caller
        "body": HEADER + VALID_DAG,
        "duplicate": True,
    },
    "4-missing-owner-and-tags": {
        "body": HEADER + '''
with DAG(
    dag_id="{dag_id}",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
) as dag:
    EmptyOperator(task_id="a")
''',
    },
    "5-slow-parse": {
        "body": HEADER + "\nimport time\n\ntime.sleep(5)  # slow top-level code\n" + VALID_DAG,
    },
    "6-exception-at-import": {
        "body": HEADER + '\nraise RuntimeError("lab: exception at import time")\n' + VALID_DAG,
    },
    "7-task-cycle": {
        "body": HEADER + VALID_DAG.replace("    a >> b\n", "    a >> b >> a\n"),
    },
}


def break_file(name: str) -> str:
    return f"teams/team-02/dags/lab_break_{name.split('-')[0]}.py"


def render(name: str, duplicate_of: str) -> str:
    spec = BREAKS[name]
    dag_id = duplicate_of if spec.get("duplicate") else f"lab_break_{name.split('-')[0]}"
    return spec["body"].format(dag_id=dag_id)

"""Raw sales to model-ready features. One run loads every new batch and rebuilds what depends on it."""

from __future__ import annotations

import datetime as dt

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

MONTH = {"type": "string", "pattern": "^([0-9]{4}-[0-9]{2})?$"}
LOAD = '/opt/pipeline/bin/lakehouse {} --from "$FIRST_MONTH" --to "$LAST_MONTH" $REPLAY'

with DAG(
    dag_id="lakehouse",
    description=__doc__,
    schedule=None,  # the source is a fixed historical file, so there is nothing to wait for
    catchup=False,
    max_active_runs=1,  # one writer at a time
    params={
        "first_month": Param(
            "", **MONTH, description="Backfill from this month (YYYY-MM); empty for no limit"
        ),
        "last_month": Param("", **MONTH, description="Backfill up to this month; empty for no limit"),
        "replay": Param(False, type="boolean", description="Load batches again that were loaded before"),
    },
    default_args={
        "retries": 1,
        "retry_delay": dt.timedelta(seconds=10),
        "execution_timeout": dt.timedelta(minutes=20),
        "append_env": True,
        "env": {
            "FIRST_MONTH": "{{ params.first_month }}",
            "LAST_MONTH": "{{ params.last_month }}",
            "REPLAY": "{{ '--replay' if params.replay else '' }}",
        },
    },
) as dag:
    land = BashOperator(task_id="land", bash_command="/opt/pipeline/bin/lakehouse land")
    bronze = BashOperator(task_id="bronze", bash_command=LOAD.format("bronze"))
    silver = BashOperator(task_id="silver", bash_command=LOAD.format("silver"))
    reconcile = BashOperator(task_id="reconcile", bash_command="/opt/pipeline/bin/lakehouse reconcile")
    gold = BashOperator(task_id="gold", bash_command="/opt/pipeline/bin/lakehouse gold")
    train = BashOperator(task_id="train", bash_command="/opt/pipeline/bin/lakehouse train")

    land >> bronze >> silver >> reconcile >> gold >> train

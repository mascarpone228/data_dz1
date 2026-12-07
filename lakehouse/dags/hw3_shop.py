from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")
CONN_ID = "trino_shop"


def read_sql(name):
    return (SQL_DIR / name).read_text(encoding="utf-8")


@dag(
    dag_id="hw3_shop",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["hw3"],
)
def hw3_shop():

    @task
    def staging():
        hook = TrinoHook(trino_conn_id=CONN_ID)
        hook.run(read_sql("staging.sql"), split_statements=True)

    @task
    def intermediate():
        hook = TrinoHook(trino_conn_id=CONN_ID)
        hook.run(read_sql("intermediate.sql"), split_statements=True)

    @task
    def facts():
        day = get_current_context()["ds"]
        hook = TrinoHook(trino_conn_id=CONN_ID)
        hook.run(read_sql("facts.sql").replace("{{ ds }}", day), split_statements=True)

    @task
    def dimensions():
        hook = TrinoHook(trino_conn_id=CONN_ID)
        hook.run(read_sql("dimensions.sql"), split_statements=True)

    @task
    def check():
        day = get_current_context()["ds"]
        hook = TrinoHook(trino_conn_id=CONN_ID)
        rows = hook.get_records(read_sql("check_day.sql").replace("{{ ds }}", day))
        if rows:
            problems = "\n".join(f"{issue}: {item}" for issue, item in rows)
            raise ValueError(f"Проверка за {day} не прошла, найдено нарушений: {len(rows)}\n{problems}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()

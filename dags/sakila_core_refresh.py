from __future__ import annotations

import pendulum
from airflow.sdk import DAG, CronDataIntervalTimetable, task
from common.course_assets import SAKILA_CORE_VERIFIED, core_table_asset
from common.make_spark_task import make_spark_task

RAW_CORE_TABLES = [
    "actor",
    "address",
    "category",
    "city",
    "country",
    "film",
    "film_actor",
    "language",
    "staff",
    "store",
]
PARQUET_CORE_TABLES = ["customer", "inventory", "rental", "payment"]
ALL_CORE_TABLES = RAW_CORE_TABLES + PARQUET_CORE_TABLES

CORE_RESOURCES = {
    "actor": (1.0, "2g", "1g"),
    "address": (1.0, "2g", "1g"),
    "category": (0.5, "2g", "1g"),
    "city": (1.0, "2g", "1g"),
    "country": (0.5, "2g", "1g"),
    "film": (1.5, "3g", "2g"),
    "film_actor": (1.0, "2g", "1g"),
    "language": (0.5, "2g", "1g"),
    "staff": (0.5, "2g", "1g"),
    "store": (0.5, "2g", "1g"),
    "customer": (1.0, "2g", "1g"),
    "inventory": (1.0, "2g", "1g"),
    "rental": (1.5, "3g", "2g"),
    "payment": (1.5, "3g", "2g"),
}

CORE_TABLE_ASSETS = {
    table_name: core_table_asset(table_name)
    for table_name in ALL_CORE_TABLES
}


CORE_SCHEDULE = CronDataIntervalTimetable(
    "0 4 * * *",
    timezone="Asia/Yekaterinburg", 
) # Время 4:00 по Екатеринбургу выбрано, чтобы Core-слой обновился перед построением витрины


@task
def log_core_refresh_success() -> None:
    print("Core-слой Sakila успешно обновлён и проверен.")


@task(trigger_rule="one_failed")
def log_core_refresh_failure() -> None:
    print("Одна из задач подготовки Core завершилась ошибкой.")
    raise RuntimeError("Ошибка Core зарегистрирована и не скрыта обработчиком")


with DAG(
    dag_id="sakila_core_refresh",
    description="По расписанию пересчитывает Core-слой Sakila с помощью Spark.",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Yekaterinburg"),
    schedule=CORE_SCHEDULE,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    is_paused_upon_creation=True,
    tags=["course", "spark", "core", "scheduled"],
) as dag:
    raw_sakila = make_spark_task(
        task_id="raw_sakila",
        application="/opt/course/jobs/raw/raw_sakila.py",
        driver_memory="2g",
        cpus=1.5,
        mem_limit="3g",
        retries=1,
        execution_timeout=pendulum.duration(minutes=30),
        extra_submit_arguments=[
            "--jars",
            "/opt/course/input/sqlite-jdbc-3.45.1.0.jar",
        ],
    )

    core_tasks = {}
    for table_name in ALL_CORE_TABLES:
        cpus, mem_limit, driver_memory = CORE_RESOURCES[table_name]
        core_tasks[table_name] = make_spark_task(
            task_id=f"core_{table_name}",
            application=f"/opt/course/jobs/core/core_{table_name}.py",
            driver_memory=driver_memory,
            cpus=cpus,
            mem_limit=mem_limit,
            retries=1,
            execution_timeout=pendulum.duration(minutes=20),
            outlets=[CORE_TABLE_ASSETS[table_name]],
        )

    core_validate = make_spark_task(
        task_id="core_validate",
        application="/opt/course/jobs/core/core_validate.py",
        driver_memory="2g",
        cpus=1.0,
        mem_limit="3g",
        retries=0,
        execution_timeout=pendulum.duration(minutes=20),
        outlets=[SAKILA_CORE_VERIFIED]
    )
    success_log = log_core_refresh_success()
    failure_log = log_core_refresh_failure()

    raw_sakila >> [core_tasks[table_name] for table_name in RAW_CORE_TABLES] >> core_validate
    [core_tasks[table_name] for table_name in PARQUET_CORE_TABLES] >> core_validate

    core_validate >> success_log
    [raw_sakila, *core_tasks.values(), core_validate] >> failure_log

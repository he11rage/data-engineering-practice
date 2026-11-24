from __future__ import annotations

import os

import pendulum

from airflow.sdk import CronDataIntervalTimetable, DAG, get_current_context, task

from common.make_dbt_task import make_dbt_task


DATAMART_DAG_ID = os.getenv("DATAMART_RENTAL_SALES_DAG_ID", "datamart_rental_sales")

PIPELINE_SCHEDULE = CronDataIntervalTimetable(
    "0 5 * * *",
    timezone="Asia/Yekaterinburg",
) # Ежедневно в 5:00 по Екатеринбургу, чтобы витрина была готова к началу рабочего дня. Интервал [03:00 предыдущего дня, 03:00 текущего дня)

@task
def show_processing_interval() -> None:
    """Показывает порцию, назначенную текущему DAG Run."""
    context = get_current_context()
    interval_start = context.get("data_interval_start")
    interval_end = context.get("data_interval_end")

    if interval_start is None or interval_end is None:
        print("Ручной запуск не получил временной интервал.")
        return

    print(f"Начало интервала: {interval_start}")
    print(f"Конец интервала: {interval_end}")
    print("Конечная граница не входит в обрабатываемый интервал.")


@task
def log_success_to_external_system() -> None:
    """Имитирует отправку успешного статуса во внешнюю систему."""
    
    context = get_current_context()
    interval_start = context.get("data_interval_start")
    interval_end = context.get("data_interval_end")
    dag_id = context.get("dag").dag_id
    run_id = context.get("run_id")
    
    result = {
        "status": "success",
        "dag_id": dag_id,
        "run_id": run_id,
        "data_interval_start": interval_start,
        "data_interval_end": interval_end
    }
    print(result)


@task(trigger_rule="one_failed")
def log_failure_to_external_system() -> None:
    """Имитирует отправку ошибки и сохраняет ошибочный статус DAG Run."""
    
    context = get_current_context()
    interval_start = context.get("data_interval_start")
    interval_end = context.get("data_interval_end")
    dag_id = context.get("dag").dag_id
    run_id = context.get("run_id")
    
    result = {
        "status": "failed",
        "dag_id": dag_id,
        "run_id": run_id,
        "data_interval_start": interval_start,
        "data_interval_end": interval_end
    }
    print(result)
    raise RuntimeError("Выполнение DAG завершилось с ошибкой.")


with DAG(
    dag_id=DATAMART_DAG_ID,
    description="По расписанию строит и проверяет аналитическую витрину Sakila.",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Yekaterinburg"),
    schedule=PIPELINE_SCHEDULE,
    catchup=False, # False потому что витрина не зависит от предыдущих запусков и строится полностью заново
    max_active_runs=1, # 1 чтобы одновременные запуски не мешали друг другу, так как витрина строится полностью заново
    tags=["course", "dbt", "clickhouse"],
) as dag:
    interval = show_processing_interval()

    dbt_debug = make_dbt_task(
        task_id="dbt_debug",
        dbt_arguments=["debug"],
        retries=3, # 3 попытки на случай временных проблем с соединением
        retry_delay=pendulum.duration(seconds=30), # 30 секунд между попытками, чтобы дать время на восстановление соединения
        execution_timeout=pendulum.duration(minutes=2), # 2 минуты на выполнение, так как debug обычно выполняется быстро
    )

    dbt_run = make_dbt_task(
        task_id="dbt_run",
        dbt_arguments=[
            "run",
            "--full-refresh",
            "--select",
            "+rental_sales",
        ],
        retries=0, # 0 так как ошибка выполнения dbt_run должна быть сразу видна и исправлена, повторные попытки не помогут
        retry_delay=pendulum.duration(minutes=1),
        execution_timeout=pendulum.duration(minutes=15),
    )

    dbt_test = make_dbt_task(
        task_id="dbt_test",
        dbt_arguments=[
            "test",
            "--select",
            "+rental_sales",
        ],
        retries=0, # 0 потому что повторные попытки не помогут, если данные некорректны
        retry_delay=pendulum.duration(minutes=1),
        execution_timeout=pendulum.duration(minutes=5),
    )

    success_log = log_success_to_external_system()
    failure_log = log_failure_to_external_system()


    dbt_debug >> interval >> dbt_run >> dbt_test # dbt_debug и show_processing_interval идут последовательно, так как проверка соединения должна быть успешной перед фиксацией интервала

    dbt_test >> success_log # dbt_test должен завершиться успешно для логирования
    [dbt_debug, interval, dbt_run, dbt_test] >> failure_log # Любая из задач может завершиться с ошибкой, поэтому failure_log зависит от всех задач

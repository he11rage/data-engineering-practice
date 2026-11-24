from __future__ import annotations

import math

import pendulum

from airflow.sdk import CronDataIntervalTimetable, DAG, Param, get_current_context, task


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
FAIL_TASK_OPTIONS = [
    "",
    "raw_sakila",
    *[f"core_{table_name}" for table_name in ALL_CORE_TABLES],
    "core_validate",
]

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


# TODO 1. Сохраните расписание одинаковым с sakila_core_refresh.
CORE_SCHEDULE = CronDataIntervalTimetable(
    "0 4 * * *",
    timezone="Asia/Yekaterinburg",
)


@task
def log_core_refresh_success() -> None:
    print("Облегчённый Core-DAG успешно прошёл все этапы.")


@task(trigger_rule="one_failed")
def log_core_refresh_failure() -> None:
    print("Одна из облегчённых задач Core завершилась ошибкой.")
    raise RuntimeError("Ошибка Core зарегистрирована и не скрыта обработчиком")


@task
def run_lightweight_task(
    task_name: str,
    application: str,
    driver_memory: str,
    cpus: float,
    mem_limit: str,
) -> None:
    """Показывает планируемый Spark-запуск, не создавая DockerOperator."""
    print(
        {
            "task": task_name,
            "application": application,
            "driver_memory": driver_memory,
            "cpus": cpus,
            "mem_limit": mem_limit,
            "spark_master": f"local[{max(1, math.ceil(cpus))}]",
            "mode": "lightweight",
        }
    )

    fail_task = get_current_context()["params"].get("fail_task", "")
    if fail_task == task_name:
        raise RuntimeError(f"Тестовая ошибка задачи {task_name}")


with DAG(
    dag_id="sakila_core_refresh_lightweight",
    description="Запускает тот же Core-граф без выполнения Spark-расчётов.",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Yekaterinburg"),
    schedule=CORE_SCHEDULE,
    catchup=False,
    max_active_runs=1,
    # TODO 2. Выберите max_active_tasks и сравните критический путь.
    max_active_tasks=4,
    is_paused_upon_creation=True,
    params={
        "fail_task": Param(
            "",
            type="string",
            enum=FAIL_TASK_OPTIONS,
            description="Задача, которая должна завершиться тестовой ошибкой.",
        )
    },
    tags=["course", "core", "scheduled", "lightweight"],
) as dag:
    raw_sakila = run_lightweight_task.override(
        task_id="raw_sakila",
        retries=0,
        execution_timeout=pendulum.duration(minutes=30),
    )(
        task_name="raw_sakila",
        application="/opt/course/jobs/raw/raw_sakila.py",
        driver_memory="2g",
        cpus=1.5,
        mem_limit="3g",
    )

    core_tasks = {}
    for table_name in ALL_CORE_TABLES:
        cpus, mem_limit, driver_memory = CORE_RESOURCES[table_name]
        core_tasks[table_name] = run_lightweight_task.override(
            task_id=f"core_{table_name}",
            retries=0,
            execution_timeout=pendulum.duration(minutes=20),
        )(
            task_name=f"core_{table_name}",
            application=f"/opt/course/jobs/core/core_{table_name}.py",
            driver_memory=driver_memory,
            cpus=cpus,
            mem_limit=mem_limit,
        )

    core_validate = run_lightweight_task.override(
        task_id="core_validate",
        retries=0,
        execution_timeout=pendulum.duration(minutes=20),
    )(
        task_name="core_validate",
        application="/opt/course/jobs/core/core_validate.py",
        driver_memory="2g",
        cpus=1.0,
        mem_limit="3g",
    )
    success_log = log_core_refresh_success()
    failure_log = log_core_refresh_failure()

    # TODO 3. Постройте такой же граф, как в sakila_core_refresh.
    # Самостоятельно выберите параллельный или более последовательный порядок.

    # TODO 4. Подключите success_log после успешной валидации, а failure_log
    # напрямую к облегчённым задачам, ошибки которых нужно зарегистрировать.


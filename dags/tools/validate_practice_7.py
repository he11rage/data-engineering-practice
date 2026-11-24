from __future__ import annotations

import argparse
import importlib
import sys
from pathlib import Path
from typing import Any


DAGS_DIRECTORY = Path(__file__).resolve().parents[1]
if str(DAGS_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(DAGS_DIRECTORY))


MAIN_TASKS = {
    "show_processing_interval",
    "dbt_debug",
    "dbt_run",
    "dbt_test",
    "log_success_to_external_system",
    "log_failure_to_external_system",
}
CORE_TABLES = {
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
    "customer",
    "inventory",
    "rental",
    "payment",
}
CORE_TASKS = {
    "raw_sakila",
    *{f"core_{table_name}" for table_name in CORE_TABLES},
    "core_validate",
    "log_core_refresh_success",
    "log_core_refresh_failure",
}
S3_VARIABLE_NAMES = {
    "course_s3_key",
    "course_s3_secret_key",
    "course_s3_region",
    "course_s3_endpoint",
}


class Validation:
    def __init__(self) -> None:
        self.errors: list[str] = []

    def require(self, condition: bool, message: str) -> None:
        if not condition:
            self.errors.append(message)


def task_ids(dag: Any) -> set[str]:
    return set(dag.task_dict)


def ancestors(dag: Any, task_id: str) -> set[str]:
    result: set[str] = set()
    pending = list(dag.task_dict[task_id].upstream_task_ids)

    while pending:
        upstream_id = pending.pop()
        if upstream_id in result:
            continue
        result.add(upstream_id)
        pending.extend(dag.task_dict[upstream_id].upstream_task_ids)

    return result


def trigger_rule_value(task: Any) -> str:
    return getattr(task.trigger_rule, "value", str(task.trigger_rule))


def timetable_signature(dag: Any) -> tuple[str, str, str]:
    timetable = dag.timetable
    return (
        type(timetable).__name__,
        str(getattr(timetable, "summary", "")),
        str(getattr(timetable, "timezone", "")),
    )


def check_task_set(validation: Validation, dag: Any, expected: set[str], name: str) -> None:
    actual = task_ids(dag)
    missing = sorted(expected - actual)
    extra = sorted(actual - expected)
    validation.require(not missing, f"{name}: отсутствуют задачи: {', '.join(missing)}")
    validation.require(not extra, f"{name}: найдены лишние задачи: {', '.join(extra)}")


def check_airflow_variables(validation: Validation) -> None:
    from airflow.sdk import Variable

    missing = []
    for variable_name in sorted(S3_VARIABLE_NAMES):
        value = Variable.get(variable_name, default=None)
        if not value or not str(value).strip():
            missing.append(variable_name)

    validation.require(
        not missing,
        "Не созданы или пусты Airflow Variables: " + ", ".join(missing),
    )


def check_infrastructure(
    validation: Validation,
    main_module: Any,
    real_module: Any,
    light_module: Any,
) -> None:
    from airflow.providers.docker.operators.docker import DockerOperator

    main_dag = main_module.dag
    real_dag = real_module.dag
    light_dag = light_module.dag

    check_task_set(validation, main_dag, MAIN_TASKS, "datamart_rental_sales")
    check_task_set(validation, real_dag, CORE_TASKS, "sakila_core_refresh")
    check_task_set(validation, light_dag, CORE_TASKS, "sakila_core_refresh_lightweight")

    validation.require(
        timetable_signature(real_dag) == timetable_signature(light_dag),
        "Расписания двух Core-DAG должны совпадать.",
    )
    validation.require(
        real_module.RAW_CORE_TABLES == light_module.RAW_CORE_TABLES
        and real_module.PARQUET_CORE_TABLES == light_module.PARQUET_CORE_TABLES
        and real_module.CORE_RESOURCES == light_module.CORE_RESOURCES,
        "Списки Core-таблиц или CORE_RESOURCES различаются между двумя Core-DAG.",
    )
    validation.require(
        not any(isinstance(task, DockerOperator) for task in light_dag.tasks),
        "Lightweight-DAG не должен содержать DockerOperator.",
    )
    check_airflow_variables(validation)


def check_main_solution(validation: Validation, module: Any) -> None:
    dag = module.dag
    validation.require(
        type(dag.timetable).__name__ != "NullTimetable",
        "datamart_rental_sales: выберите расписание в TODO 1.",
    )
    validation.require(
        {"show_processing_interval", "dbt_debug"} <= ancestors(dag, "dbt_run"),
        "dbt_run должен ждать show_processing_interval и dbt_debug.",
    )
    validation.require(
        "dbt_run" in ancestors(dag, "dbt_test"),
        "dbt_test должен ждать dbt_run.",
    )
    validation.require(
        "dbt_test" in ancestors(dag, "log_success_to_external_system"),
        "Успешная ветвь должна ждать dbt_test.",
    )

    failure = dag.task_dict["log_failure_to_external_system"]
    required_failure_upstreams = {
        "show_processing_interval",
        "dbt_debug",
        "dbt_run",
        "dbt_test",
    }
    validation.require(
        required_failure_upstreams <= failure.upstream_task_ids,
        "Ошибочная ветвь должна напрямую получать состояния всех основных задач.",
    )
    validation.require(
        trigger_rule_value(failure) == "one_failed",
        'Для ошибочной ветви требуется trigger_rule="one_failed".',
    )

    source = Path(module.__file__).read_text(encoding="utf-8")
    validation.require(
        "raise NotImplementedError" not in source,
        "Завершите TODO 6: функции логирования всё ещё содержат NotImplementedError.",
    )


def check_core_solution(validation: Validation, module: Any, dag_name: str) -> None:
    dag = module.dag

    for table_name in module.RAW_CORE_TABLES:
        validation.require(
            "raw_sakila" in ancestors(dag, f"core_{table_name}"),
            f"{dag_name}: core_{table_name} должен ждать raw_sakila.",
        )

    all_core_task_ids = {f"core_{table_name}" for table_name in module.ALL_CORE_TABLES}
    validation.require(
        all_core_task_ids <= ancestors(dag, "core_validate"),
        f"{dag_name}: core_validate должен ждать все четырнадцать Core-задач.",
    )
    validation.require(
        "core_validate" in ancestors(dag, "log_core_refresh_success"),
        f"{dag_name}: успешная ветвь должна ждать core_validate.",
    )

    failure = dag.task_dict["log_core_refresh_failure"]
    required_failure_upstreams = {"raw_sakila", "core_validate", *all_core_task_ids}
    validation.require(
        required_failure_upstreams <= failure.upstream_task_ids,
        f"{dag_name}: ошибочная ветвь должна напрямую получать состояния задач подготовки.",
    )
    validation.require(
        trigger_rule_value(failure) == "one_failed",
        f'{dag_name}: для ошибочной ветви требуется trigger_rule="one_failed".',
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Проверка практической работы 7.")
    parser.add_argument(
        "--infrastructure-only",
        action="store_true",
        help="Проверить заготовку и Airflow Variables без проверки студенческих TODO.",
    )
    parser.add_argument(
        "--core",
        choices=("real", "lightweight"),
        help="Выбранный студентом вариант Core-DAG для итоговой проверки.",
    )
    args = parser.parse_args()
    if not args.infrastructure_only and args.core is None:
        parser.error("для итоговой проверки укажите --core real или --core lightweight")
    return args


def main() -> int:
    args = parse_args()
    validation = Validation()

    try:
        main_module = importlib.import_module("datamart_rental_sales")
        real_module = importlib.import_module("sakila_core_refresh")
        light_module = importlib.import_module("sakila_core_refresh_lightweight")
    except Exception as error:
        print(f"ОШИБКА: DAG не импортируются: {error}")
        return 1

    check_infrastructure(validation, main_module, real_module, light_module)

    if not args.infrastructure_only:
        check_main_solution(validation, main_module)
        if args.core == "real":
            check_core_solution(validation, real_module, "sakila_core_refresh")
        else:
            check_core_solution(
                validation,
                light_module,
                "sakila_core_refresh_lightweight",
            )

    if validation.errors:
        print("Проверка не пройдена:")
        for error in validation.errors:
            print(f"- {error}")
        return 1

    print("Проверка пройдена: нарушений не найдено.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

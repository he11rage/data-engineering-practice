from __future__ import annotations

import argparse
import importlib
import sys
from pathlib import Path
from typing import Any


DAGS_DIRECTORY = Path(__file__).resolve().parents[1]
if str(DAGS_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(DAGS_DIRECTORY))


CORE_TABLES = (
    "actor", "address", "category", "city", "country", "film", "film_actor",
    "language", "staff", "store", "customer", "inventory", "rental", "payment",
)
CONSUMER_TABLES = ("payment", "rental", "inventory", "film")
REAL_ASSET_URI = "x-course://sakila/core/verified"
SIMULATED_ASSET_URI = "x-course-demo://sakila/core/simulated"


def table_asset_uri(table_name: str, *, simulated: bool) -> str:
    scheme = "x-course-demo" if simulated else "x-course"
    return f"{scheme}://sakila/core/table/{table_name}"


class Validation:
    def __init__(self) -> None:
        self.errors: list[str] = []

    def require(self, condition: bool, message: str) -> None:
        if not condition:
            self.errors.append(message)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Проверка практической работы 8.")
    parser.add_argument(
        "--mode",
        choices=("real", "lightweight"),
        required=True,
        help="Проверяемая цепочка: реальные расчёты или функции-заглушки.",
    )
    return parser.parse_args()


def asset_uris(value: Any, seen: set[int] | None = None) -> set[str]:
    """Извлекает URI из Asset, списка или выражения расписания Airflow."""
    if value is None:
        return set()
    if seen is None:
        seen = set()
    value_id = id(value)
    if value_id in seen:
        return set()
    seen.add(value_id)

    uri = getattr(value, "uri", None)
    result = {str(uri)} if uri else set()
    if isinstance(value, dict):
        for key, item in value.items():
            result.update(asset_uris(key, seen))
            result.update(asset_uris(item, seen))
        return result
    if isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            result.update(asset_uris(item, seen))
        return result

    iter_assets = getattr(value, "iter_assets", None)
    if callable(iter_assets):
        try:
            for item in iter_assets():
                result.update(asset_uris(item, seen))
        except TypeError:
            pass
    for attribute in (
        "asset_condition", "asset_expression", "assets", "objects", "operands",
    ):
        nested = getattr(value, attribute, None)
        if nested is not None and nested is not value:
            result.update(asset_uris(nested, seen))
    return result


def task_asset_uris(task: Any, attribute: str) -> set[str]:
    return asset_uris(getattr(task, attribute, []))


def check_core_outlets(
    validation: Validation,
    module: Any,
    *,
    simulated: bool,
    whole_core_uri: str,
    dag_name: str,
) -> None:
    dag = module.dag
    validation.require(
        set(getattr(module, "ALL_CORE_TABLES", [])) == set(CORE_TABLES),
        f"{dag_name}: создайте Asset для каждой Core-таблицы.",
    )

    for table_name in CORE_TABLES:
        task_id = f"core_{table_name}"
        task = dag.task_dict.get(task_id)
        expected_uri = table_asset_uri(table_name, simulated=simulated)
        publishers = [
            candidate
            for candidate in dag.tasks
            if expected_uri in task_asset_uris(candidate, "outlets")
        ]
        validation.require(
            task is not None
            and task_asset_uris(task, "outlets") == {expected_uri}
            and len(publishers) == 1
            and publishers[0].task_id == task_id,
            f"{dag_name}: существующая задача {task_id} должна публиковать Asset своей таблицы.",
        )

    core_validate = dag.task_dict.get("core_validate")
    whole_core_publishers = [
        task
        for task in dag.tasks
        if whole_core_uri in task_asset_uris(task, "outlets")
    ]
    validation.require(
        core_validate is not None
        and whole_core_uri in task_asset_uris(core_validate, "outlets")
        and len(whole_core_publishers) == 1
        and whole_core_publishers[0].task_id == "core_validate",
        f"{dag_name}: существующая core_validate должна публиковать Asset всего слоя.",
    )
    validation.require(
        whole_core_uri not in asset_uris(dag.timetable),
        f"{dag_name} должен сохранять временное расписание, а не ждать свой Asset.",
    )


def check_consumer(
    validation: Validation,
    module: Any,
    *,
    simulated: bool,
    dag_name: str,
) -> None:
    dag = module.dag
    expected = {
        table_asset_uri(table_name, simulated=simulated)
        for table_name in CONSUMER_TABLES
    }
    validation.require(
        asset_uris(dag.timetable) == expected,
        f"{dag_name} должен ждать только четыре входных табличных Asset.",
    )

    interval_task = dag.task_dict.get("show_processing_interval")
    if interval_task is None:
        validation.require(
            False,
            f"{dag_name}: сохраните диагностическую задачу из предыдущей практики.",
        )
    else:
        validation.require(
            task_asset_uris(interval_task, "inlets") == expected,
            f"{dag_name}: диагностическая задача должна объявить четыре входных Asset.",
        )

    source = Path(module.__file__).read_text(encoding="utf-8")
    validation.require(
        "triggering_asset_events" in source,
        f"{dag_name}: выведите URI событий, вызвавших запуск.",
    )


def check_lightweight_safety(
    validation: Validation,
    producer_module: Any,
    consumer_module: Any | None,
) -> None:
    from airflow.providers.docker.operators.docker import DockerOperator

    published = set()
    for task in producer_module.dag.tasks:
        published.update(task_asset_uris(task, "outlets"))
    validation.require(
        not any(uri.startswith("x-course://") for uri in published),
        "Lightweight producer не должен публиковать Assets реальных данных.",
    )
    if consumer_module is not None:
        validation.require(
            not any(
                uri.startswith("x-course://")
                for uri in asset_uris(consumer_module.dag.timetable)
            ),
            "Lightweight consumer не должен ждать реальные Assets.",
        )
        validation.require(
            not any(isinstance(task, DockerOperator) for task in consumer_module.dag.tasks),
            "Lightweight consumer должен использовать функции-заглушки.",
        )


def main() -> int:
    args = parse_args()
    validation = Validation()
    try:
        assets_module = importlib.import_module("common.course_assets")
        light_producer = importlib.import_module("sakila_core_refresh_lightweight")
    except Exception as error:
        print(f"ОШИБКА: модули практики 8 не импортируются: {error}")
        return 1

    real_producer = None
    real_consumer = None
    light_consumer = None
    try:
        if args.mode == "real":
            real_producer = importlib.import_module("sakila_core_refresh")
            real_consumer = importlib.import_module("datamart_rental_sales")
        else:
            light_consumer = importlib.import_module("datamart_rental_sales_lightweight")
    except Exception as error:
        print(
            "ОШИБКА: не найден выбранный собственный DAG. "
            "Сначала подготовьте файлы по методичке: "
            f"{error}"
        )
        return 1

    validation.require(
        assets_module.SAKILA_CORE_VERIFIED.uri == REAL_ASSET_URI,
        f"URI общего реального Asset должен быть {REAL_ASSET_URI}.",
    )
    validation.require(
        assets_module.SAKILA_CORE_SIMULATED.uri == SIMULATED_ASSET_URI,
        f"URI общего имитационного Asset должен быть {SIMULATED_ASSET_URI}.",
    )
    for table_name in CORE_TABLES:
        validation.require(
            assets_module.core_table_asset(table_name).uri
            == table_asset_uri(table_name, simulated=False),
            f"Неверный URI реального табличного Asset: {table_name}.",
        )
        validation.require(
            assets_module.simulated_core_table_asset(table_name).uri
            == table_asset_uri(table_name, simulated=True),
            f"Неверный URI имитационного табличного Asset: {table_name}.",
        )

    check_lightweight_safety(validation, light_producer, light_consumer)
    if args.mode == "real":
        assert real_producer is not None and real_consumer is not None
        check_core_outlets(
            validation,
            real_producer,
            simulated=False,
            whole_core_uri=REAL_ASSET_URI,
            dag_name="sakila_core_refresh",
        )
        check_consumer(
            validation,
            real_consumer,
            simulated=False,
            dag_name="datamart_rental_sales",
        )
    else:
        assert light_consumer is not None
        check_core_outlets(
            validation,
            light_producer,
            simulated=True,
            whole_core_uri=SIMULATED_ASSET_URI,
            dag_name="sakila_core_refresh_lightweight",
        )
        check_consumer(
            validation,
            light_consumer,
            simulated=True,
            dag_name="datamart_rental_sales_lightweight",
        )

    if validation.errors:
        print("Проверка не пройдена:")
        for error in validation.errors:
            print(f"- {error}")
        return 1

    print(
        f"Проверка пройдена: режим {args.mode} публикует Assets существующими "
        "задачами, а consumer ждёт только нужные входы."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

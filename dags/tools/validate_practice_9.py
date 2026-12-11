from __future__ import annotations

import importlib.util
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import ModuleType
from typing import Any


MONITOR_PATH = Path(__file__).with_name("airflow_monitor.py")
TASKS_PATH = Path(__file__).with_name("airflow_monitor_tasks.py")


class Validation:
    def __init__(self) -> None:
        self.errors: list[str] = []

    def check(self, name: str, action: Any) -> None:
        try:
            action()
            print(f"OK: {name}")
        except Exception as error:
            self.errors.append(f"{name}: {error}")


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def load_monitor() -> ModuleType:
    spec = importlib.util.spec_from_file_location("student_airflow_monitor", MONITOR_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Не удалось загрузить {MONITOR_PATH}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def healthy_components() -> dict[str, Any]:
    return {
        "metadatabase": {"status": "healthy"},
        "scheduler": {"status": "healthy"},
        "dag_processor": {"status": "healthy"},
        "triggerer": {"status": None},
    }


def run_payload(
    *,
    run_id: str,
    state: str,
    start: datetime,
    end: datetime | None,
    duration_seconds: float | None,
) -> dict[str, Any]:
    return {
        "dag_run_id": run_id,
        "state": state,
        "run_after": start.isoformat(),
        "start_date": start.isoformat(),
        "end_date": end.isoformat() if end else None,
        "duration": duration_seconds,
    }


def alert_codes(report: dict[str, Any]) -> set[str]:
    alerts = report.get("alerts")
    require(isinstance(alerts, list), "поле alerts должно быть списком")
    codes = set()
    for alert in alerts:
        require(isinstance(alert, dict), "каждый alert должен быть словарём")
        code = alert.get("code")
        require(isinstance(code, str) and code, "у каждого alert нужен непустой code")
        codes.add(code)
    return codes


def make_report(
    module: ModuleType,
    *,
    now: datetime,
    health: dict[str, Any] | None = None,
    latest: dict[str, Any] | None,
    latest_success: dict[str, Any] | None,
    tasks: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    report = module.build_report(
        dag_id="datamart_rental_sales",
        health=health or healthy_components(),
        latest_run=latest,
        latest_successful_run=latest_success,
        task_instances=tasks or [],
        checked_at=now,
        freshness_minutes=1500,
        max_runtime_minutes=60,
    )
    require(isinstance(report, dict), "build_report должен вернуть словарь")
    require(report.get("dag_id") == "datamart_rental_sales", "в отчёте потерян dag_id")
    require(report.get("status") in {"ok", "alert"}, "status должен быть ok или alert")
    require("checked_at" in report, "в отчёте отсутствует checked_at")
    require(isinstance(report.get("components"), dict), "в отчёте отсутствуют components для страницы")
    require(isinstance(report.get("thresholds"), dict), "в отчёте отсутствуют thresholds для страницы")
    require(isinstance(report.get("tasks"), list), "в отчёте отсутствует список tasks для страницы")
    require("problem_task_ids" in report, "в отчёте отсутствует problem_task_ids")
    return report


def check_source_completed(module: ModuleType) -> None:
    source = TASKS_PATH.read_text(encoding="utf-8")
    require(
        "raise NotImplementedError" not in source,
        "в airflow_monitor_tasks.py остались незавершённые функции",
    )
    require(callable(module.get_latest_run), "отсутствует get_latest_run")
    require(callable(module.get_dags), "отсутствует get_dags")
    require(callable(module.get_recent_runs), "отсутствует get_recent_runs")
    require(callable(module.get_task_instances), "отсутствует get_task_instances")
    require(callable(module.get_problem_task_ids), "отсутствует get_problem_task_ids")
    require(callable(module.detect_alert_codes), "отсутствует detect_alert_codes")
    require(callable(module.summarize_task_instances), "отсутствует summarize_task_instances")
    require(callable(module.build_report), "отсутствует build_report")
    require(callable(module.build_overview_report), "отсутствует build_overview_report")


def check_api_calls(module: ModuleType) -> None:
    calls: list[dict[str, Any]] = []

    def fake_request(base_url: str, path: str, **kwargs: Any) -> dict[str, Any]:
        calls.append({"base_url": base_url, "path": path, **kwargs})
        if path.endswith("/taskInstances"):
            return {"task_instances": [{"task_id": "dbt_test", "state": "success"}]}
        if "/empty_dag/" in path:
            return {"dag_runs": []}
        return {"dag_runs": [{"dag_run_id": "scheduled__1", "state": "success"}]}

    original = module.request_json
    module.request_json = fake_request
    try:
        latest = module.get_latest_run(
            "http://airflow",
            "token",
            "datamart/rental sales",
            state="success",
        )
        tasks = module.get_task_instances(
            "http://airflow",
            "token",
            "datamart/rental sales",
            "scheduled/2026-11-28",
        )
        empty = module.get_latest_run(
            "http://airflow",
            "token",
            "empty_dag",
        )
    finally:
        module.request_json = original

    require(latest and latest.get("dag_run_id") == "scheduled__1", "не извлечён dag_runs[0]")
    require(tasks and tasks[0].get("task_id") == "dbt_test", "не извлечено поле task_instances")
    require(empty is None, "для пустого dag_runs функция должна вернуть None")
    require(len(calls) == 3, "ожидалось ровно три API-вызова")

    run_call = calls[0]
    require(
        run_call["path"] == "/api/v2/dags/datamart%2Frental%20sales/dagRuns",
        "dag_id должен быть закодирован в пути dagRuns",
    )
    query = run_call.get("query", {})
    require(query.get("limit") == 1, "для последнего запуска нужен limit=1")
    order_by = query.get("order_by")
    require(
        order_by == ["-run_after"] or order_by == "-run_after",
        "запуски нужно сортировать по -run_after",
    )
    require(query.get("state") in (["success"], "success"), "фильтр state не передан")
    require(run_call.get("token") == "token", "JWT не передан в запрос DAG Run")

    task_call = calls[1]
    require(
        task_call["path"]
        == "/api/v2/dags/datamart%2Frental%20sales/dagRuns/scheduled%2F2026-11-28/taskInstances",
        "dag_id и dag_run_id должны быть закодированы в пути taskInstances",
    )
    require(task_call.get("token") == "token", "JWT не передан в запрос Task Instance")
    require(
        task_call.get("query", {}).get("limit") == 100,
        "для Task Instance нужна первая страница limit=100",
    )


def check_task_instance_pagination(module: ModuleType) -> None:
    calls: list[dict[str, Any]] = []

    def fake_request(base_url: str, path: str, **kwargs: Any) -> dict[str, Any]:
        calls.append({"base_url": base_url, "path": path, **kwargs})
        query = kwargs.get("query", {})
        offset = query.get("offset", 0)
        if offset == 0:
            return {
                "task_instances": [
                    {"task_id": f"mapped_task_{index}", "state": "success"}
                    for index in range(100)
                ],
                "total_entries": 102,
            }
        if offset == 100:
            return {
                "task_instances": [
                    {"task_id": "mapped_task_100", "state": "success"},
                    {"task_id": "mapped_task_101", "state": "failed"},
                ],
                "total_entries": 102,
            }
        raise AssertionError(f"Неожиданный offset Task Instance: {offset}")

    original = module.request_json
    module.request_json = fake_request
    try:
        tasks = module.get_task_instances(
            "http://airflow",
            "token",
            "mapped_dag",
            "scheduled__mapped",
        )
    finally:
        module.request_json = original

    require(len(tasks) == 102, "пагинация должна вернуть все 102 Task Instance")
    require(tasks[-1].get("task_id") == "mapped_task_101", "потеряна последняя страница задач")
    require(len(calls) == 2, "для 102 задач ожидались две страницы")
    require(calls[0].get("query", {}).get("limit") == 100, "первая страница должна иметь limit=100")
    require(calls[1].get("query", {}).get("offset") == 100, "вторая страница должна иметь offset=100")


def check_problem_tasks(module: ModuleType) -> None:
    tasks = [
        {"task_id": "dbt_run", "state": "failed"},
        {"task_id": "dbt_test", "state": "upstream_failed"},
        {"task_id": "dbt_debug", "state": "success"},
        {"task_id": "dbt_run", "state": "failed"},
    ]
    actual = module.get_problem_task_ids(tasks)
    require(actual == ["dbt_run", "dbt_test"], "нужны уникальные отсортированные проблемные task_id")


def check_all_dag_api(module: ModuleType) -> None:
    calls: list[dict[str, Any]] = []

    def fake_request(base_url: str, path: str, **kwargs: Any) -> dict[str, Any]:
        calls.append({"base_url": base_url, "path": path, **kwargs})
        if path == "/api/v2/dags":
            return {
                "dags": [
                    {"dag_id": "z_pipeline", "is_paused": False},
                    {"dag_id": "a_pipeline", "is_paused": True},
                ],
                "total_entries": 2,
            }
        return {
            "dag_runs": [
                {"dag_run_id": "scheduled__2", "state": "success"},
                {"dag_run_id": "scheduled__1", "state": "failed"},
            ]
        }

    original = module.request_json
    module.request_json = fake_request
    try:
        dags = module.get_dags("http://airflow", "token")
        runs = module.get_recent_runs(
            "http://airflow",
            "token",
            "a pipeline",
            limit=5,
        )
    finally:
        module.request_json = original

    require([dag.get("dag_id") for dag in dags] == ["a_pipeline", "z_pipeline"], "DAG нужно сортировать")
    require(len(runs) == 2, "история запусков потеряна")
    require(len(calls) == 2, "ожидались запрос списка DAG и истории запусков")
    require(calls[0]["path"] == "/api/v2/dags", "используйте стабильный endpoint списка DAG")
    require(calls[0].get("token") == "token", "JWT не передан в список DAG")
    require(calls[0].get("query", {}).get("limit") == 100, "список DAG должен поддерживать пагинацию")
    require(
        calls[1]["path"] == "/api/v2/dags/a%20pipeline/dagRuns",
        "dag_id истории должен быть URL-кодирован",
    )
    require(calls[1].get("query", {}).get("limit") == 5, "не применён лимит истории")


def check_monitoring_rules(module: ModuleType) -> None:
    now = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    recent_success = run_payload(
        run_id="scheduled__recent",
        state="success",
        start=now - timedelta(minutes=20),
        end=now - timedelta(minutes=10),
        duration_seconds=600,
    )

    ok_report = make_report(
        module,
        now=now,
        latest=recent_success,
        latest_success=recent_success,
        tasks=[
            {"task_id": "dbt_debug", "state": "success", "duration": 30, "try_number": 1},
            {"task_id": "dbt_test", "state": "skipped", "duration": 0, "try_number": 1},
        ],
    )
    require(ok_report["status"] == "ok", "здоровый свежий запуск должен дать status=ok")
    require(not alert_codes(ok_report), "у здорового свежего запуска не должно быть alerts")
    require(
        [task.get("task_id") for task in ok_report["tasks"]] == ["dbt_debug", "dbt_test"],
        "tasks должны быть отсортированы по task_id",
    )
    require(ok_report["tasks"][0].get("duration_minutes") == 0.5, "duration задач нужно перевести в минуты")

    tasks_html = module.render_html(ok_report)
    require("Задачи без failed/upstream_failed (2)" in tasks_html, "нет свёрнутой таблицы обычных задач")
    require("<details>" in tasks_html and "dbt_debug" in tasks_html, "таблица задач должна быть закрыта через details")

    no_runs = make_report(module, now=now, latest=None, latest_success=None)
    require({"no_runs", "no_successful_runs"} <= alert_codes(no_runs), "не обработано отсутствие запусков")

    failed = run_payload(
        run_id="scheduled__failed",
        state="failed",
        start=now - timedelta(minutes=15),
        end=now - timedelta(minutes=5),
        duration_seconds=600,
    )
    failed_report = make_report(
        module,
        now=now,
        latest=failed,
        latest_success=recent_success,
        tasks=[{"task_id": "dbt_run", "state": "failed"}],
    )
    require("run_failed" in alert_codes(failed_report), "failed DAG Run должен создать run_failed")
    require(failed_report["problem_task_ids"] == ["dbt_run"], "в отчёт не попала проблемная задача")

    running = run_payload(
        run_id="scheduled__running",
        state="running",
        start=now - timedelta(minutes=90),
        end=None,
        duration_seconds=None,
    )
    stuck_report = make_report(module, now=now, latest=running, latest_success=recent_success)
    require("run_stuck" in alert_codes(stuck_report), "долгий running/queued запуск должен создать run_stuck")

    slow = run_payload(
        run_id="scheduled__slow",
        state="success",
        start=now - timedelta(minutes=80),
        end=now - timedelta(minutes=10),
        duration_seconds=4200,
    )
    slow_report = make_report(module, now=now, latest=slow, latest_success=slow)
    require("slow_run" in alert_codes(slow_report), "долгий завершённый запуск должен создать slow_run")

    stale = run_payload(
        run_id="scheduled__stale",
        state="success",
        start=now - timedelta(minutes=2010),
        end=now - timedelta(minutes=2000),
        duration_seconds=600,
    )
    stale_report = make_report(module, now=now, latest=stale, latest_success=stale)
    require("data_stale" in alert_codes(stale_report), "старый успешный запуск должен создать data_stale")

    unhealthy = healthy_components()
    unhealthy["scheduler"] = {"status": "unhealthy"}
    component_report = make_report(
        module,
        now=now,
        health=unhealthy,
        latest=recent_success,
        latest_success=recent_success,
    )
    require("component_unhealthy" in alert_codes(component_report), "нездоровый компонент не обнаружен")

    html = module.render_html(component_report)
    require("<!doctype html>" in html.lower(), "render_html не вернул HTML-документ")
    require("datamart_rental_sales" in html, "на странице не показан dag_id")
    require("component_unhealthy" in html, "на странице не показан код alert")
    require("scheduler" in html and "unhealthy" in html, "на странице не показано состояние компонента")
    require("https://" not in html and "http://" not in html, "HTML должен работать без внешних ресурсов")

    recovered_report = make_report(
        module,
        now=now,
        latest=recent_success,
        latest_success=recent_success,
        tasks=[{"task_id": "publish", "state": "success", "duration": 60, "try_number": 1}],
    )
    old_failure = run_payload(
        run_id="scheduled__old_failure",
        state="failed",
        start=now - timedelta(hours=2),
        end=now - timedelta(hours=1, minutes=50),
        duration_seconds=600,
    )
    module.attach_run_history(
        recovered_report,
        [recent_success, old_failure],
        {
            "scheduled__old_failure": [
                {"task_id": "dbt_run", "state": "failed", "duration": 120, "try_number": 2}
            ]
        },
    )
    module.attach_dag_metadata(
        recovered_report,
        {"dag_id": "datamart_rental_sales", "is_paused": False, "owners": ["course"], "tags": [{"name": "mart"}]},
    )
    require("recent_run_failed" in alert_codes(recovered_report), "восстановившийся DAG должен помнить недавний сбой")
    require(
        recovered_report["recent_failures"][0]["problem_task_ids"] == ["dbt_run"],
        "в истории сбоя потеряна проблемная задача",
    )

    overview = module.build_overview_report(
        health=healthy_components(),
        dag_reports=[recovered_report],
        checked_at=now,
        freshness_minutes=1500,
        max_runtime_minutes=60,
        recent_run_limit=5,
    )
    require(overview["summary"]["total_dags"] == 1, "общая сводка неверно считает DAG")
    require(overview["summary"]["recent_failed_runs"] == 1, "общая сводка не считает сбои")
    overview_html = module.render_html(overview)
    require("Обзор Airflow DAG" in overview_html, "нет общей страницы по DAG")
    require("Со сбоями" in overview_html and "dag-search" in overview_html, "нет фильтра или поиска DAG")
    require("scheduled__old_failure" in overview_html, "нет детализации ошибочного запуска")
    require("dbt_run" in overview_html, "нет детализации проблемной задачи")
    require("https://" not in overview_html and "http://" not in overview_html, "общая страница должна быть автономной")


def main() -> int:
    validation = Validation()
    try:
        module = load_monitor()
    except Exception as error:
        print(f"Проверка не пройдена: монитор не импортируется: {error}")
        return 1

    validation.check("заготовка завершена", lambda: check_source_completed(module))
    validation.check("маршруты и параметры Public API", lambda: check_api_calls(module))
    validation.check("пагинация Task Instance", lambda: check_task_instance_pagination(module))
    validation.check("список DAG и история запусков", lambda: check_all_dag_api(module))
    validation.check("диагностика Task Instance", lambda: check_problem_tasks(module))
    validation.check("правила статуса, длительности и свежести", lambda: check_monitoring_rules(module))

    if validation.errors:
        print("\nПроверка не пройдена:")
        for error in validation.errors:
            print(f"- {error}")
        return 1

    print("\nПроверка пройдена: монитор корректно обрабатывает учебные сценарии.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

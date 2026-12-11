"""Небольшая учебная часть практики 9.

Инфраструктура запросов, обход всех DAG, JSON и HTML уже реализованы в
airflow_monitor.py. Студент завершает только четыре функции ниже.

Подсказка по типам после разбора JSON:
- объект JSON -> dict Python;
- массив JSON -> list Python;
- true/false -> True/False;
- null -> None.

Параметр request_json — уже готовая функция. Ей передают base_url, path,
token и query, а она возвращает разобранный dict. HTTP и JWT реализовывать
здесь не требуется.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import quote


def get_latest_run(
    request_json: Any,
    base_url: str,
    token: str,
    dag_id: str,
    *,
    state: str | None = None,
) -> dict[str, Any] | None:
    """Возвращает последний DAG Run, при необходимости нужного состояния.

    Пример входа: dag_id="datamart_rental_sales", state="success".
    Пример ответа request_json:
    {"dag_runs": [{"dag_run_id": "scheduled__1", "state": "success"}]}
    Ожидаемый результат функции: первый словарь из dag_runs.
    Для {"dag_runs": []} результатом должен быть None.
    """
    dag_id_encoding = quote(dag_id, safe='')
    path = f"/api/v2/dags/{dag_id_encoding}/dagRuns"
    query = {
        'limit': 1,
        'order_by': ['-run_after']
    }
    
    if state is not None:
        query['state'] = [state]
    
    response = request_json(
                base_url=base_url, 
                path=path, 
                query=query,
                token=token
        )
    
    dag_runs = response.get('dag_runs')
    
    if dag_runs is not None and len(dag_runs) > 0:
        return dag_runs[0]
    
    return None


def get_task_instances(
    request_json: Any,
    base_url: str,
    token: str,
    dag_id: str,
    dag_run_id: str,
) -> list[dict[str, Any]]:
    """Возвращает задачи выбранного запуска.

    Пример ответа request_json:
    {"task_instances": [
        {"task_id": "dbt_run", "state": "failed"},
        {"task_id": "dbt_test", "state": "upstream_failed"}
    ]}
    Ожидаемый результат: список из поля task_instances без внешней обёртки.
    """
    dag_id_encoding = quote(dag_id, safe="")
    dag_run_id_encoding = quote(dag_run_id, safe="")
    path = f"/api/v2/dags/{dag_id_encoding}/dagRuns/{dag_run_id_encoding}/taskInstances"
    response = request_json(
        base_url,
        path,
        token=token,
        query={"limit": 100},
    )
    task_instances = response.get('task_instances')
    return task_instances


def get_problem_task_ids(
    task_instances: list[dict[str, Any]],
    problem_states: set[str],
) -> list[str]:
    """Возвращает уникальные task_id в проблемных состояниях.

    Пример входа:
    [{"task_id": "load", "state": "failed"},
     {"task_id": "check", "state": "success"},
     {"task_id": "load", "state": "failed"}]
    При problem_states={"failed", "upstream_failed"}
    ожидаемый результат: ["load"].
    """
    problem_tasks = set()
    for task in task_instances:
        if task.get('state') in problem_states:
            problem_tasks.add(task.get('task_id'))
    
    return sorted(problem_tasks)


def detect_alert_codes(
    *,
    component_statuses: dict[str, Any],
    has_latest_run: bool,
    latest_run_state: str | None,
    latest_runtime_minutes: float | None,
    has_successful_run: bool,
    successful_run_age_minutes: float | None,
    freshness_minutes: int,
    max_runtime_minutes: int,
) -> list[str]:
    """Возвращает только коды обнаруженных проблем.

    Пример нормы:
    components все healthy, latest_run_state="success",
    latest_runtime_minutes=12, successful_run_age_minutes=20,
    пороги 60 и 1500 -> [].

    Пример двух независимых проблем:
    latest_run_state="failed", successful_run_age_minutes=1600,
    пороги 60 и 1500 -> ["run_failed", "data_stale"].
    """
    codes = []
    
    states = component_statuses.values()
    
    if not all('healthy' == state for state in states):
        codes.append('component_unhealthy')
            
    if not has_latest_run:
        codes.append('no_runs')
        
    if latest_run_state == 'failed':
        codes.append('run_failed')
        
    if latest_run_state == 'queued' or (
        latest_run_state == 'running' 
        and latest_runtime_minutes is not None
        and latest_runtime_minutes > max_runtime_minutes):
        codes.append('run_stuck')
    
    if (latest_run_state == 'success' 
        and latest_runtime_minutes is not None
        and latest_runtime_minutes > max_runtime_minutes):
        codes.append('slow_run')
        
    if not has_successful_run:
        codes.append('no_successful_runs')
    
    if (successful_run_age_minutes is not None
        and successful_run_age_minutes > freshness_minutes):
        codes.append('data_stale')
    
    return codes

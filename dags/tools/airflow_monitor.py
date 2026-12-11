from __future__ import annotations

import argparse
import getpass
import json
import sys
from datetime import datetime, timezone
from html import escape
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


HEALTH_COMPONENTS = ("metadatabase", "scheduler", "dag_processor")
PROBLEM_TASK_STATES = {"failed", "upstream_failed"}


def request_json(
    base_url: str,
    path: str,
    *,
    token: str | None = None,
    method: str = "GET",
    body: dict[str, Any] | None = None,
    query: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Выполняет JSON-запрос к Airflow без сторонних библиотек."""
    url = base_url.rstrip("/") + path
    if query:
        url += "?" + urlencode(query, doseq=True)

    headers = {"Accept": "application/json"}
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    if token:
        headers["Authorization"] = f"Bearer {token}"

    request = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(request, timeout=15) as response:
            return json.load(response)
    except HTTPError as error:
        details = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Airflow API вернул HTTP {error.code}: {details}") from error
    except URLError as error:
        raise RuntimeError(f"Airflow API недоступен: {error.reason}") from error


def get_access_token(base_url: str, username: str, password: str) -> str:
    payload = request_json(
        base_url,
        "/auth/token",
        method="POST",
        body={"username": username, "password": password},
    )
    token = payload.get("access_token")
    if not isinstance(token, str) or not token:
        raise RuntimeError("Airflow не вернул access_token.")
    return token


def get_health(base_url: str) -> dict[str, Any]:
    return request_json(base_url, "/api/v2/monitor/health")


def get_dags(base_url: str, token: str) -> list[dict[str, Any]]:
    """Получает все DAG с простой пагинацией Public API."""
    dags: list[dict[str, Any]] = []
    limit = 100
    offset = 0
    while True:
        payload = request_json(
            base_url,
            "/api/v2/dags",
            token=token,
            query={"limit": limit, "offset": offset, "order_by": "dag_id"},
        )
        page = payload.get("dags")
        if not isinstance(page, list):
            raise RuntimeError("Ответ Airflow не содержит список dags.")
        dags.extend(item for item in page if isinstance(item, dict))
        offset += len(page)
        total_entries = payload.get("total_entries")
        if not page or len(page) < limit:
            break
        if isinstance(total_entries, int) and offset >= total_entries:
            break
    return sorted(dags, key=lambda dag: str(dag.get("dag_id", "")))


def get_latest_run(
    base_url: str,
    token: str,
    dag_id: str,
    *,
    state: str | None = None,
) -> dict[str, Any] | None:
    from airflow_monitor_tasks import get_latest_run as solve

    return solve(request_json, base_url, token, dag_id, state=state)


def get_recent_runs(
    base_url: str,
    token: str,
    dag_id: str,
    *,
    limit: int,
) -> list[dict[str, Any]]:
    """Возвращает несколько последних запусков для истории состояния DAG."""
    payload = request_json(
        base_url,
        f"/api/v2/dags/{quote(dag_id, safe='')}/dagRuns",
        token=token,
        query={"limit": limit, "order_by": ["-run_after"]},
    )
    runs = payload.get("dag_runs")
    if not isinstance(runs, list):
        raise RuntimeError("Ответ Airflow не содержит список dag_runs.")
    return [run for run in runs if isinstance(run, dict)]


def get_task_instances(
    base_url: str,
    token: str,
    dag_id: str,
    dag_run_id: str,
) -> list[dict[str, Any]]:
    from airflow_monitor_tasks import get_task_instances as solve

    page_size = 100
    first_page = solve(request_json, base_url, token, dag_id, dag_run_id)
    task_instances = list(first_page)
    page = first_page
    offset = len(page)
    path = (
        f"/api/v2/dags/{quote(dag_id, safe='')}/dagRuns/"
        f"{quote(dag_run_id, safe='')}/taskInstances"
    )

    # Студент реализует только первую страницу. Готовый runtime продолжает
    # пагинацию, чтобы mapped tasks после первых 100 не потерялись в отчёте.
    while len(page) == page_size:
        payload = request_json(
            base_url,
            path,
            token=token,
            query={"limit": page_size, "offset": offset},
        )
        page = payload.get("task_instances")
        if not isinstance(page, list):
            raise RuntimeError("Ответ Airflow не содержит список task_instances.")
        task_instances.extend(page)
        offset += len(page)
        total_entries = payload.get("total_entries")
        if isinstance(total_entries, int) and offset >= total_entries:
            break

    return task_instances


def parse_airflow_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def minutes_between(later: datetime, earlier: datetime | None) -> float | None:
    if earlier is None:
        return None
    return round((later - earlier).total_seconds() / 60, 1)


def get_problem_task_ids(task_instances: list[dict[str, Any]]) -> list[str]:
    from airflow_monitor_tasks import get_problem_task_ids as solve

    return solve(task_instances, PROBLEM_TASK_STATES)


def summarize_task_instances(task_instances: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Готовит безопасную краткую сводку задач для JSON и HTML."""
    summary = []
    for task_instance in task_instances:
        duration = task_instance.get("duration")
        duration_minutes = (
            round(float(duration) / 60, 1)
            if isinstance(duration, (int, float))
            else None
        )
        summary.append(
            {
                "task_id": task_instance.get("task_id"),
                "state": task_instance.get("state"),
                "duration_minutes": duration_minutes,
                "try_number": task_instance.get("try_number"),
            }
        )
    return sorted(summary, key=lambda task: str(task.get("task_id", "")))


def summarize_runs(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Оставляет в истории только поля, полезные для диагностики."""
    summary = []
    for run in runs:
        duration = run.get("duration")
        summary.append(
            {
                "dag_run_id": run.get("dag_run_id"),
                "state": run.get("state"),
                "run_after": run.get("run_after"),
                "start_date": run.get("start_date"),
                "end_date": run.get("end_date"),
                "duration_minutes": (
                    round(float(duration) / 60, 1)
                    if isinstance(duration, (int, float))
                    else None
                ),
            }
        )
    return summary


def detect_alert_codes(**observation: Any) -> list[str]:
    """Передаёт нормализованное наблюдение в небольшую учебную функцию."""
    from airflow_monitor_tasks import detect_alert_codes as solve

    return solve(**observation)


def build_report(
    *,
    dag_id: str,
    health: dict[str, Any],
    latest_run: dict[str, Any] | None,
    latest_successful_run: dict[str, Any] | None,
    task_instances: list[dict[str, Any]],
    checked_at: datetime,
    freshness_minutes: int,
    max_runtime_minutes: int,
) -> dict[str, Any]:
    """Готовит JSON-контракт; студент реализует только выбор кодов alert."""
    checked_at = checked_at.astimezone(timezone.utc)
    component_statuses = {}
    for component in HEALTH_COMPONENTS:
        payload = health.get(component)
        component_statuses[component] = (
            payload.get("status") if isinstance(payload, dict) else None
        )

    latest_summary = None
    latest_state = None
    latest_runtime_minutes = None
    if latest_run is not None:
        latest_state = str(latest_run.get("state"))
        duration = latest_run.get("duration")
        duration_minutes = (
            round(float(duration) / 60, 1)
            if isinstance(duration, (int, float))
            else None
        )
        if latest_state in {"queued", "running"}:
            started_at = parse_airflow_datetime(
                latest_run.get("start_date") or latest_run.get("run_after")
            )
            latest_runtime_minutes = minutes_between(checked_at, started_at)
        else:
            latest_runtime_minutes = duration_minutes
        latest_summary = {
            "dag_run_id": latest_run.get("dag_run_id"),
            "state": latest_state,
            "start_date": latest_run.get("start_date"),
            "end_date": latest_run.get("end_date"),
            "duration_minutes": duration_minutes,
        }

    success_summary = None
    successful_run_age_minutes = None
    if latest_successful_run is not None:
        finished_at = parse_airflow_datetime(latest_successful_run.get("end_date"))
        successful_run_age_minutes = minutes_between(checked_at, finished_at)
        success_summary = {
            "dag_run_id": latest_successful_run.get("dag_run_id"),
            "end_date": latest_successful_run.get("end_date"),
            "age_minutes": successful_run_age_minutes,
        }

    alert_codes = detect_alert_codes(
        component_statuses=component_statuses,
        has_latest_run=latest_run is not None,
        latest_run_state=latest_state,
        latest_runtime_minutes=latest_runtime_minutes,
        has_successful_run=latest_successful_run is not None,
        successful_run_age_minutes=successful_run_age_minutes,
        freshness_minutes=freshness_minutes,
        max_runtime_minutes=max_runtime_minutes,
    )
    alerts = [{"code": code} for code in alert_codes]
    return {
        "status": "ok" if not alerts else "alert",
        "dag_id": dag_id,
        "checked_at": checked_at.isoformat(),
        "components": component_statuses,
        "thresholds": {
            "freshness_minutes": freshness_minutes,
            "max_runtime_minutes": max_runtime_minutes,
        },
        "latest_run": latest_summary,
        "latest_successful_run": success_summary,
        "tasks": summarize_task_instances(task_instances),
        "problem_task_ids": get_problem_task_ids(task_instances),
        "alerts": alerts,
    }


def attach_run_history(
    report: dict[str, Any],
    recent_runs: list[dict[str, Any]],
    tasks_by_run: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    """Добавляет историю запусков и сохраняет сведения о недавних сбоях."""
    report["recent_runs"] = summarize_runs(recent_runs)
    recent_failures = []
    for run in recent_runs:
        if run.get("state") != "failed":
            continue
        run_id = str(run.get("dag_run_id", ""))
        tasks = tasks_by_run.get(run_id, [])
        run_summary = summarize_runs([run])[0]
        run_summary["problem_task_ids"] = get_problem_task_ids(tasks)
        run_summary["problem_tasks"] = [
            task
            for task in summarize_task_instances(tasks)
            if task.get("state") in PROBLEM_TASK_STATES
        ]
        recent_failures.append(run_summary)
    report["recent_failures"] = recent_failures

    alerts = report.get("alerts")
    if not isinstance(alerts, list):
        alerts = []
        report["alerts"] = alerts
    codes = {item.get("code") for item in alerts if isinstance(item, dict)}
    if recent_failures and "run_failed" not in codes:
        alerts.append({"code": "recent_run_failed", "count": len(recent_failures)})
        report["status"] = "alert"
    return report


def attach_dag_metadata(report: dict[str, Any], dag: dict[str, Any]) -> dict[str, Any]:
    """Добавляет в отчёт справочные поля DAG без секретов и исходного кода."""
    tags = dag.get("tags")
    tag_names = []
    if isinstance(tags, list):
        for tag in tags:
            if isinstance(tag, dict) and tag.get("name"):
                tag_names.append(str(tag["name"]))
            elif isinstance(tag, str):
                tag_names.append(tag)
    owners = dag.get("owners")
    is_paused = bool(dag.get("is_paused"))
    report["is_paused"] = is_paused
    report["owners"] = [str(owner) for owner in owners] if isinstance(owners, list) else []
    report["tags"] = sorted(set(tag_names))
    report["timetable_summary"] = dag.get("timetable_summary")
    if is_paused:
        alerts = report.get("alerts")
        if isinstance(alerts, list):
            report["alerts"] = [
                item
                for item in alerts
                if not isinstance(item, dict)
                or item.get("code") not in {"no_runs", "no_successful_runs", "data_stale"}
            ]
            report["status"] = "ok" if not report["alerts"] else "alert"
    return report


def build_overview_report(
    *,
    health: dict[str, Any],
    dag_reports: list[dict[str, Any]],
    checked_at: datetime,
    freshness_minutes: int,
    max_runtime_minutes: int,
    recent_run_limit: int,
) -> dict[str, Any]:
    """Объединяет отчёты DAG в один переносимый снимок Airflow."""
    component_statuses = {}
    global_alerts = []
    for component in HEALTH_COMPONENTS:
        payload = health.get(component)
        value = payload.get("status") if isinstance(payload, dict) else None
        component_statuses[component] = value
        if value != "healthy":
            global_alerts.append(
                {"code": "component_unhealthy", "component": component, "status": value}
            )

    def sort_key(dag: dict[str, Any]) -> tuple[int, str]:
        if dag.get("recent_failures"):
            priority = 0
        elif dag.get("status") != "ok":
            priority = 1
        elif dag.get("is_paused"):
            priority = 2
        else:
            priority = 3
        return priority, str(dag.get("dag_id", ""))

    ordered = sorted(dag_reports, key=sort_key)
    failed_dags = sum(bool(dag.get("recent_failures")) for dag in ordered)
    alert_dags = sum(dag.get("status") != "ok" for dag in ordered)
    recent_failed_runs = sum(len(dag.get("recent_failures", [])) for dag in ordered)
    summary = {
        "total_dags": len(ordered),
        "healthy_dags": sum(
            dag.get("status") == "ok" and not dag.get("is_paused") for dag in ordered
        ),
        "dags_with_alerts": alert_dags,
        "dags_with_recent_failures": failed_dags,
        "recent_failed_runs": recent_failed_runs,
        "paused_dags": sum(bool(dag.get("is_paused")) for dag in ordered),
    }
    return {
        "status": "alert" if global_alerts or alert_dags else "ok",
        "checked_at": checked_at.astimezone(timezone.utc).isoformat(),
        "components": component_statuses,
        "thresholds": {
            "freshness_minutes": freshness_minutes,
            "max_runtime_minutes": max_runtime_minutes,
            "recent_run_limit": recent_run_limit,
        },
        "summary": summary,
        "alerts": global_alerts,
        "dags": ordered,
    }


def _render_single_dag_html(report: dict[str, Any]) -> str:
    """Создаёт автономную HTML-страницу без CDN и JavaScript-запросов."""
    status = str(report.get("status", "unknown"))
    status_class = "ok" if status == "ok" else "alert"
    dag_id = escape(str(report.get("dag_id", "—")))
    checked_at = escape(str(report.get("checked_at", "—")))

    components = report.get("components")
    if not isinstance(components, dict):
        components = {}
    component_cards = []
    for name in HEALTH_COMPONENTS:
        value = str(components.get(name, "unknown"))
        css_class = "ok" if value == "healthy" else "alert"
        component_cards.append(
            f'<div class="card"><span>{escape(name)}</span>'
            f'<strong class="{css_class}">{escape(value)}</strong></div>'
        )

    latest = report.get("latest_run")
    if not isinstance(latest, dict):
        latest = {}
    successful = report.get("latest_successful_run")
    if not isinstance(successful, dict):
        successful = {}
    thresholds = report.get("thresholds")
    if not isinstance(thresholds, dict):
        thresholds = {}

    alert_explanations = {
        "component_unhealthy": ("Компонент Airflow нездоров", "Проверить контейнеры и логи Airflow."),
        "no_runs": ("У DAG нет запусков", "Проверить паузу, расписание и Asset Events."),
        "run_failed": ("Последний запуск завершился ошибкой", "Открыть проблемные задачи и их логи."),
        "run_stuck": ("Запуск выполняется слишком долго", "Проверить очередь, ресурсы и внешние системы."),
        "slow_run": ("Завершённый запуск превысил норматив", "Сравнить объём данных и длительность задач."),
        "no_successful_runs": ("Нет успешных запусков", "Сначала устранить ошибки полного процесса."),
        "data_stale": ("Успешный результат устарел", "Проверить расписание и последующие неуспешные попытки."),
    }
    alerts = report.get("alerts")
    if not isinstance(alerts, list):
        alerts = []
    alert_rows = []
    for alert in alerts:
        if not isinstance(alert, dict):
            continue
        code = str(alert.get("code", "unknown"))
        title, action = alert_explanations.get(code, (code, "Изучить подробности JSON-отчёта."))
        alert_rows.append(
            "<tr>"
            f"<td><code>{escape(code)}</code></td>"
            f"<td>{escape(title)}</td>"
            f"<td>{escape(action)}</td>"
            "</tr>"
        )
    if not alert_rows:
        alert_rows.append('<tr><td colspan="3" class="ok">Нарушений не найдено</td></tr>')

    problem_tasks = report.get("problem_task_ids")
    if not isinstance(problem_tasks, list):
        problem_tasks = []
    problem_text = ", ".join(escape(str(task_id)) for task_id in problem_tasks) or "нет"

    tasks = report.get("tasks")
    if not isinstance(tasks, list):
        tasks = []
    normal_tasks = [
        task
        for task in tasks
        if isinstance(task, dict) and task.get("state") not in PROBLEM_TASK_STATES
    ]
    normal_task_rows = []
    for task in normal_tasks:
        duration = task.get("duration_minutes")
        duration_text = "—" if duration is None else str(duration)
        try_number = task.get("try_number")
        try_text = "—" if try_number is None else str(try_number)
        normal_task_rows.append(
            "<tr>"
            f"<td><code>{escape(str(task.get('task_id', '—')))}</code></td>"
            f"<td>{escape(str(task.get('state', '—')))}</td>"
            f"<td>{escape(duration_text)}</td>"
            f"<td>{escape(try_text)}</td>"
            "</tr>"
        )
    if not normal_task_rows:
        normal_task_rows.append('<tr><td colspan="4" class="muted">Нет задач для отображения</td></tr>')
    raw_json = escape(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Мониторинг {dag_id}</title>
  <style>
    :root {{ color-scheme: light dark; font-family: system-ui, sans-serif; }}
    body {{ max-width: 1100px; margin: 0 auto; padding: 24px; background: #f4f6f8; color: #17212b; }}
    header, section {{ background: white; border-radius: 14px; padding: 20px; margin-bottom: 16px; box-shadow: 0 2px 10px #0001; }}
    header {{ display: flex; justify-content: space-between; gap: 16px; align-items: center; }}
    h1, h2 {{ margin: 0 0 12px; }}
    .badge {{ padding: 8px 14px; border-radius: 999px; font-weight: 700; text-transform: uppercase; }}
    .badge.ok {{ background: #d7f5df; color: #126b2d; }}
    .badge.alert {{ background: #ffe0df; color: #a11b16; }}
    .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 12px; }}
    .card {{ border: 1px solid #d8dee4; border-radius: 10px; padding: 14px; display: flex; flex-direction: column; gap: 8px; }}
    .ok {{ color: #167238; }} .alert {{ color: #b42318; }}
    table {{ width: 100%; border-collapse: collapse; }}
    th, td {{ text-align: left; padding: 10px; border-bottom: 1px solid #d8dee4; vertical-align: top; }}
    code, pre {{ font-family: ui-monospace, monospace; }}
    pre {{ overflow: auto; background: #111827; color: #e5e7eb; padding: 14px; border-radius: 10px; }}
    .muted {{ color: #667085; }}
    @media (prefers-color-scheme: dark) {{
      body {{ background: #111827; color: #e5e7eb; }}
      header, section {{ background: #1f2937; }}
      .card, th, td {{ border-color: #475467; }}
      .muted {{ color: #aab4c0; }}
    }}
  </style>
</head>
<body>
  <header>
    <div><h1>{dag_id}</h1><div class="muted">Проверено: {checked_at}</div></div>
    <div class="badge {status_class}">{escape(status)}</div>
  </header>
  <section><h2>Компоненты Airflow</h2><div class="grid">{''.join(component_cards)}</div></section>
  <section>
    <h2>Пайплайн и свежесть</h2>
    <div class="grid">
      <div class="card"><span>Последний запуск</span><strong>{escape(str(latest.get('state', 'нет')))}</strong></div>
      <div class="card"><span>Длительность</span><strong>{escape(str(latest.get('duration_minutes', '—')))} мин</strong></div>
      <div class="card"><span>Последний успех</span><strong>{escape(str(successful.get('age_minutes', '—')))} мин назад</strong></div>
      <div class="card"><span>Порог свежести</span><strong>{escape(str(thresholds.get('freshness_minutes', '—')))} мин</strong></div>
    </div>
    <p><strong>Проблемные задачи:</strong> {problem_text}</p>
  </section>
  <section>
    <h2>Выводы и действия</h2>
    <table><thead><tr><th>Код</th><th>Вывод</th><th>Следующий шаг</th></tr></thead>
    <tbody>{''.join(alert_rows)}</tbody></table>
  </section>
  <section>
    <details>
      <summary>Задачи без failed/upstream_failed ({len(normal_tasks)})</summary>
      <table><thead><tr><th>task_id</th><th>Состояние</th><th>Минуты</th><th>Попытка</th></tr></thead>
      <tbody>{''.join(normal_task_rows)}</tbody></table>
    </details>
  </section>
  <section><details><summary>Исходные данные JSON</summary><pre>{raw_json}</pre></details></section>
</body>
</html>
"""


def _display(value: Any, suffix: str = "") -> str:
    if value is None or value == "":
        return "—"
    return escape(f"{value}{suffix}")


def _render_task_rows(tasks: list[dict[str, Any]]) -> str:
    rows = []
    for task in tasks:
        if not isinstance(task, dict):
            continue
        state = str(task.get("state", "unknown"))
        css_class = "bad" if state in PROBLEM_TASK_STATES else "good"
        rows.append(
            "<tr>"
            f"<td><code>{_display(task.get('task_id'))}</code></td>"
            f'<td><span class="state {css_class}">{escape(state)}</span></td>'
            f"<td>{_display(task.get('duration_minutes'))}</td>"
            f"<td>{_display(task.get('try_number'))}</td>"
            "</tr>"
        )
    return "".join(rows) or '<tr><td colspan="4" class="muted">Нет данных о задачах</td></tr>'


def _render_dag_panel(dag: dict[str, Any]) -> str:
    dag_id = str(dag.get("dag_id", "—"))
    latest = dag.get("latest_run") if isinstance(dag.get("latest_run"), dict) else {}
    successful = (
        dag.get("latest_successful_run")
        if isinstance(dag.get("latest_successful_run"), dict)
        else {}
    )
    recent_runs = dag.get("recent_runs") if isinstance(dag.get("recent_runs"), list) else []
    failures = dag.get("recent_failures") if isinstance(dag.get("recent_failures"), list) else []
    alerts = dag.get("alerts") if isinstance(dag.get("alerts"), list) else []
    tasks = dag.get("tasks") if isinstance(dag.get("tasks"), list) else []
    normal_tasks = [
        task
        for task in tasks
        if isinstance(task, dict) and task.get("state") not in PROBLEM_TASK_STATES
    ]
    paused = bool(dag.get("is_paused"))
    if failures:
        kind, label = "failure", "есть сбои"
    elif dag.get("status") != "ok":
        kind, label = "alert", "требует внимания"
    elif paused:
        kind, label = "paused", "на паузе"
    else:
        kind, label = "ok", "норма"

    alert_explanations = {
        "component_unhealthy": "Компонент Airflow нездоров",
        "no_runs": "У DAG нет запусков",
        "run_failed": "Последний запуск завершился ошибкой",
        "recent_run_failed": "Среди недавних запусков была ошибка",
        "run_stuck": "Запуск выполняется дольше порога",
        "slow_run": "Завершённый запуск превысил норматив",
        "no_successful_runs": "Нет успешных запусков",
        "data_stale": "Последний успешный результат устарел",
    }
    alert_rows = []
    for item in alerts:
        if not isinstance(item, dict):
            continue
        code = str(item.get("code", "unknown"))
        alert_rows.append(
            f"<tr><td><code>{escape(code)}</code></td>"
            f"<td>{escape(alert_explanations.get(code, code))}</td></tr>"
        )
    if not alert_rows:
        alert_rows.append('<tr><td colspan="2" class="good">Активных предупреждений нет</td></tr>')

    run_rows = []
    for run in recent_runs:
        if not isinstance(run, dict):
            continue
        state = str(run.get("state", "unknown"))
        css_class = "bad" if state == "failed" else ("warn" if state in {"queued", "running"} else "good")
        run_rows.append(
            "<tr>"
            f"<td><code>{_display(run.get('dag_run_id'))}</code></td>"
            f'<td><span class="state {css_class}">{escape(state)}</span></td>'
            f"<td>{_display(run.get('start_date'))}</td>"
            f"<td>{_display(run.get('end_date'))}</td>"
            f"<td>{_display(run.get('duration_minutes'))}</td>"
            "</tr>"
        )
    if not run_rows:
        run_rows.append('<tr><td colspan="5" class="muted">Запусков пока нет</td></tr>')

    failure_blocks = []
    for failure in failures:
        if not isinstance(failure, dict):
            continue
        problem_tasks = failure.get("problem_tasks")
        if not isinstance(problem_tasks, list):
            problem_tasks = []
        failure_blocks.append(
            '<details class="failure-detail">'
            f"<summary><code>{_display(failure.get('dag_run_id'))}</code> · "
            f"{_display(failure.get('end_date'))}</summary>"
            '<div class="table-wrap"><table><thead><tr><th>task_id</th><th>Состояние</th>'
            f"<th>Минуты</th><th>Попытка</th></tr></thead><tbody>{_render_task_rows(problem_tasks)}"
            "</tbody></table></div></details>"
        )
    failure_html = "".join(failure_blocks) or '<p class="muted">В выбранной истории ошибок нет.</p>'

    owners = dag.get("owners") if isinstance(dag.get("owners"), list) else []
    tags = dag.get("tags") if isinstance(dag.get("tags"), list) else []
    search_text = " ".join([dag_id, *map(str, owners), *map(str, tags)]).lower()
    open_attribute = " open" if kind in {"failure", "alert"} else ""
    return f"""
    <details class="dag-panel {kind}" data-kind="{kind}" data-search="{escape(search_text)}"{open_attribute}>
      <summary>
        <span class="dag-name"><code>{escape(dag_id)}</code><small>{_display(dag.get('timetable_summary'))}</small></span>
        <span class="dag-facts"><span>{len(failures)} сбоев</span><span>последний: {_display(latest.get('state'))}</span></span>
        <span class="badge {kind}">{label}</span>
      </summary>
      <div class="dag-body">
        <div class="meta-grid">
          <div><span>Последний запуск</span><strong>{_display(latest.get('state'))}</strong></div>
          <div><span>Длительность</span><strong>{_display(latest.get('duration_minutes'), ' мин')}</strong></div>
          <div><span>Последний успех</span><strong>{_display(successful.get('age_minutes'), ' мин назад')}</strong></div>
          <div><span>Пауза</span><strong>{'да' if paused else 'нет'}</strong></div>
          <div><span>Владелец</span><strong>{escape(', '.join(map(str, owners)) or '—')}</strong></div>
          <div><span>Теги</span><strong>{escape(', '.join(map(str, tags)) or '—')}</strong></div>
        </div>
        <h3>Выводы</h3>
        <div class="table-wrap"><table><thead><tr><th>Код</th><th>Что произошло</th></tr></thead>
          <tbody>{''.join(alert_rows)}</tbody></table></div>
        <h3>Недавние запуски</h3>
        <div class="table-wrap"><table><thead><tr><th>dag_run_id</th><th>Состояние</th><th>Начало</th><th>Конец</th><th>Минуты</th></tr></thead>
          <tbody>{''.join(run_rows)}</tbody></table></div>
        <h3>Детализация сбоев</h3>
        {failure_html}
        <details class="tasks-detail"><summary>Задачи без failed/upstream_failed ({len(normal_tasks)})</summary>
          <div class="table-wrap"><table><thead><tr><th>task_id</th><th>Состояние</th><th>Минуты</th><th>Попытка</th></tr></thead>
            <tbody>{_render_task_rows(normal_tasks)}</tbody></table></div>
        </details>
      </div>
    </details>"""


def render_html(report: dict[str, Any]) -> str:
    """Создаёт автономный обзор всех DAG с фильтрами и детализацией."""
    dags = report.get("dags")
    if not isinstance(dags, list):
        dags = [report]
        report = {
            "status": report.get("status", "unknown"),
            "checked_at": report.get("checked_at"),
            "components": report.get("components", {}),
            "summary": {
                "total_dags": 1,
                "healthy_dags": int(report.get("status") == "ok"),
                "dags_with_alerts": int(report.get("status") != "ok"),
                "dags_with_recent_failures": int(bool(report.get("recent_failures"))),
                "recent_failed_runs": len(report.get("recent_failures", [])),
                "paused_dags": int(bool(report.get("is_paused"))),
            },
            "dags": dags,
        }

    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    components = report.get("components") if isinstance(report.get("components"), dict) else {}
    component_cards = []
    for name in HEALTH_COMPONENTS:
        state = str(components.get(name, "unknown"))
        css_class = "good" if state == "healthy" else "bad"
        component_cards.append(
            f'<div><span>{escape(name)}</span><strong class="{css_class}">{escape(state)}</strong></div>'
        )
    panels = "".join(_render_dag_panel(dag) for dag in dags if isinstance(dag, dict))
    raw_json = escape(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    overall = "ok" if report.get("status") == "ok" else "alert"
    script = """
    (() => {
      const panels = [...document.querySelectorAll('.dag-panel')];
      const search = document.querySelector('#dag-search');
      const buttons = [...document.querySelectorAll('[data-filter]')];
      let filter = 'all';
      function applyFilters() {
        const query = search.value.trim().toLowerCase();
        let visible = 0;
        panels.forEach((panel) => {
          const kindMatches = filter === 'all' || panel.dataset.kind === filter ||
            (filter === 'attention' && ['failure', 'alert'].includes(panel.dataset.kind));
          const searchMatches = panel.dataset.search.includes(query);
          panel.hidden = !(kindMatches && searchMatches);
          if (!panel.hidden) visible += 1;
        });
        document.querySelector('#visible-count').textContent = visible;
      }
      buttons.forEach((button) => button.addEventListener('click', () => {
        filter = button.dataset.filter;
        buttons.forEach((item) => item.setAttribute('aria-pressed', String(item === button)));
        applyFilters();
      }));
      search.addEventListener('input', applyFilters);
      applyFilters();
    })();
    """
    return f"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Обзор Airflow DAG</title>
<style>
:root {{ font-family: Inter, ui-sans-serif, system-ui, sans-serif; color-scheme: light; --ink:#17212b; --muted:#667085; --line:#d8dee4; --surface:#fff; --bg:#f3f6f8; --red:#b42318; --green:#167238; --amber:#9a6700; }}
* {{ box-sizing:border-box }} body {{ margin:0; background:var(--bg); color:var(--ink); font-size:16px }}
main {{ max-width:1280px; margin:auto; padding:28px 20px 56px }} header {{ display:flex; justify-content:space-between; gap:24px; align-items:flex-start; margin-bottom:20px }}
h1 {{ margin:0 0 6px; font-size:clamp(1.7rem,4vw,2.5rem) }} h2 {{ margin:0 0 14px }} h3 {{ margin:24px 0 10px; font-size:1rem }}
.muted, small {{ color:var(--muted) }} .badge {{ display:inline-flex; padding:7px 11px; border-radius:999px; font-weight:750; font-size:.86rem; white-space:nowrap }}
.badge.ok,.state.good {{ background:#d7f5df; color:#126b2d }} .badge.failure,.state.bad,.badge.alert {{ background:#ffe0df; color:#a11b16 }} .badge.paused,.state.warn {{ background:#fff0c2; color:#805500 }}
.section {{ background:var(--surface); border:1px solid var(--line); border-radius:16px; padding:20px; margin-bottom:16px; box-shadow:0 4px 18px #1018280a }}
.metric-grid,.component-grid,.meta-grid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(155px,1fr)); gap:10px }}
.metric-grid>div,.component-grid>div,.meta-grid>div {{ border:1px solid var(--line); border-radius:12px; padding:14px; display:flex; flex-direction:column; gap:5px }}
.metric-grid strong {{ font-size:1.55rem }} .component-grid span,.meta-grid span {{ color:var(--muted); font-size:.88rem }}
.toolbar {{ display:flex; flex-wrap:wrap; gap:8px; align-items:center }} input {{ flex:1 1 260px; min-width:0; padding:11px 13px; border:1px solid var(--line); border-radius:10px; font:inherit; background:white; color:inherit }}
button {{ border:1px solid var(--line); background:white; color:inherit; border-radius:10px; padding:10px 12px; font:inherit; cursor:pointer }} button[aria-pressed="true"] {{ border-color:#175cd3; background:#eaf2ff; color:#174ea6 }}
.dag-panel {{ background:white; border:1px solid var(--line); border-left:5px solid #98a2b3; border-radius:14px; margin-bottom:12px; overflow:hidden }} .dag-panel.failure {{ border-left-color:var(--red) }} .dag-panel.alert {{ border-left-color:#d92d20 }} .dag-panel.ok {{ border-left-color:var(--green) }} .dag-panel.paused {{ border-left-color:#d8a800 }}
.dag-panel>summary {{ list-style:none; cursor:pointer; display:grid; grid-template-columns:minmax(220px,1fr) auto auto; gap:16px; align-items:center; padding:16px }} .dag-panel>summary::-webkit-details-marker {{ display:none }}
.dag-name {{ display:flex; flex-direction:column; gap:4px; min-width:0 }} .dag-name code {{ overflow-wrap:anywhere; font-weight:700; font-size:.98rem }} .dag-facts {{ display:flex; gap:16px; color:var(--muted); font-size:.9rem }} .dag-body {{ border-top:1px solid var(--line); padding:18px }}
.table-wrap {{ overflow:auto }} table {{ width:100%; border-collapse:collapse; min-width:620px }} th,td {{ text-align:left; padding:10px; border-bottom:1px solid var(--line); vertical-align:top }} th {{ color:var(--muted); font-size:.84rem }} code,pre {{ font-family:ui-monospace,SFMono-Regular,Consolas,monospace }}
.state {{ display:inline-flex; border-radius:999px; padding:3px 8px; font-size:.85rem }} .good {{ color:var(--green) }} .bad {{ color:var(--red) }} .warn {{ color:var(--amber) }}
.failure-detail,.tasks-detail {{ border:1px solid var(--line); border-radius:10px; padding:11px 13px; margin:8px 0 }} .failure-detail>summary,.tasks-detail>summary {{ cursor:pointer; font-weight:650 }}
details[hidden] {{ display:none }} pre {{ max-height:520px; overflow:auto; background:#101828; color:#e4e7ec; padding:16px; border-radius:10px }}
@media(max-width:760px) {{ header {{ flex-direction:column }} .dag-panel>summary {{ grid-template-columns:1fr auto }} .dag-facts {{ grid-column:1/-1; order:3; flex-wrap:wrap }} main {{ padding:18px 12px 40px }} }}
</style></head><body><main>
<header><div><h1>Обзор Airflow DAG</h1><div class="muted">Снимок: {_display(report.get('checked_at'))}</div></div><span class="badge {overall}">{overall}</span></header>
<section class="section"><h2>Состояние в целом</h2><div class="metric-grid">
<div><span>Всего DAG</span><strong>{_display(summary.get('total_dags'))}</strong></div><div><span>С alert</span><strong>{_display(summary.get('dags_with_alerts'))}</strong></div>
<div><span>DAG с недавними сбоями</span><strong>{_display(summary.get('dags_with_recent_failures'))}</strong></div><div><span>Неуспешных запусков</span><strong>{_display(summary.get('recent_failed_runs'))}</strong></div>
<div><span>В норме</span><strong>{_display(summary.get('healthy_dags'))}</strong></div><div><span>На паузе</span><strong>{_display(summary.get('paused_dags'))}</strong></div>
</div></section>
<section class="section"><h2>Компоненты Airflow</h2><div class="component-grid">{''.join(component_cards)}</div></section>
<section class="section"><div class="toolbar"><input id="dag-search" type="search" placeholder="Поиск по DAG, владельцу или тегу" aria-label="Поиск DAG">
<button data-filter="all" aria-pressed="true">Все</button><button data-filter="failure" aria-pressed="false">Со сбоями</button><button data-filter="attention" aria-pressed="false">Требуют внимания</button><button data-filter="ok" aria-pressed="false">В норме</button><button data-filter="paused" aria-pressed="false">На паузе</button></div>
<p class="muted">Показано DAG: <span id="visible-count">{len(dags)}</span></p></section>
<section aria-label="DAG">{panels or '<div class="section muted">DAG не найдены</div>'}</section>
<section class="section"><details><summary>Полный снимок JSON</summary><pre>{raw_json}</pre></details></section>
</main><script>{script}</script></body></html>"""


def write_report_file(path_value: str, content: str) -> None:
    path = Path(path_value)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    print(f"Сохранён отчёт: {path}", file=sys.stderr)


def collect_dag_reports(
    *,
    base_url: str,
    token: str,
    dags: list[dict[str, Any]],
    health: dict[str, Any],
    checked_at: datetime,
    freshness_minutes: int,
    max_runtime_minutes: int,
    recent_run_limit: int,
) -> list[dict[str, Any]]:
    """Собирает одинаковую диагностику для каждого выбранного DAG."""
    reports = []
    for dag in dags:
        dag_id = str(dag.get("dag_id", ""))
        if not dag_id:
            continue
        recent_runs = get_recent_runs(
            base_url,
            token,
            dag_id,
            limit=recent_run_limit,
        )
        latest_run = recent_runs[0] if recent_runs else None
        latest_successful_run = get_latest_run(
            base_url,
            token,
            dag_id,
            state="success",
        )

        tasks_by_run: dict[str, list[dict[str, Any]]] = {}
        task_instances: list[dict[str, Any]] = []
        if latest_run is not None:
            latest_id = str(latest_run["dag_run_id"])
            task_instances = get_task_instances(base_url, token, dag_id, latest_id)
            tasks_by_run[latest_id] = task_instances
        for run in recent_runs:
            if run.get("state") != "failed":
                continue
            run_id = str(run.get("dag_run_id", ""))
            if run_id and run_id not in tasks_by_run:
                tasks_by_run[run_id] = get_task_instances(base_url, token, dag_id, run_id)

        report = build_report(
            dag_id=dag_id,
            health=health,
            latest_run=latest_run,
            latest_successful_run=latest_successful_run,
            task_instances=task_instances,
            checked_at=checked_at,
            freshness_minutes=freshness_minutes,
            max_runtime_minutes=max_runtime_minutes,
        )
        attach_run_history(report, recent_runs, tasks_by_run)
        attach_dag_metadata(report, dag)
        reports.append(report)
    return reports


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Обзор состояния всех Airflow DAG через Public API.",
    )
    parser.add_argument("--base-url", default="http://airflow-apiserver:8080")
    parser.add_argument(
        "--dag-id",
        default="all",
        help="DAG для фильтрации или all для обзора всех DAG (по умолчанию).",
    )
    parser.add_argument("--freshness-minutes", type=int, default=1500)
    parser.add_argument("--max-runtime-minutes", type=int, default=60)
    parser.add_argument("--recent-run-limit", type=int, default=5)
    parser.add_argument("--json-output", help="Путь для сохранения JSON внутри контейнера.")
    parser.add_argument("--html-output", help="Путь для автономной HTML-страницы внутри контейнера.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if (
        args.freshness_minutes <= 0
        or args.max_runtime_minutes <= 0
        or not 1 <= args.recent_run_limit <= 20
    ):
        print("Пороги должны быть положительными целыми числами.", file=sys.stderr)
        return 1

    username = input("Имя пользователя Airflow: ").strip()
    password = getpass.getpass("Пароль Airflow: ")

    try:
        health = get_health(args.base_url)
        token = get_access_token(args.base_url, username, password)
        dags = get_dags(args.base_url, token)
        if args.dag_id != "all":
            dags = [dag for dag in dags if dag.get("dag_id") == args.dag_id]
            if not dags:
                raise RuntimeError(f"DAG {args.dag_id!r} не найден.")
        checked_at = datetime.now(timezone.utc)
        dag_reports = collect_dag_reports(
            base_url=args.base_url,
            token=token,
            dags=dags,
            health=health,
            checked_at=checked_at,
            freshness_minutes=args.freshness_minutes,
            max_runtime_minutes=args.max_runtime_minutes,
            recent_run_limit=args.recent_run_limit,
        )
        report = build_overview_report(
            health=health,
            dag_reports=dag_reports,
            checked_at=checked_at,
            freshness_minutes=args.freshness_minutes,
            max_runtime_minutes=args.max_runtime_minutes,
            recent_run_limit=args.recent_run_limit,
        )
    except (KeyError, TypeError, ValueError, RuntimeError) as error:
        print(f"Ошибка монитора: {error}", file=sys.stderr)
        return 1

    json_report = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True)
    if args.json_output:
        write_report_file(args.json_output, json_report + "\n")
    if args.html_output:
        write_report_file(args.html_output, render_html(report))
    print(json_report)
    return 0 if report.get("status") == "ok" else 2


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import os

import pendulum
from docker.types import Mount

from airflow.providers.docker.operators.docker import DockerOperator

from course_paths import require_host_path


DBT_IMAGE = os.getenv("DBT_IMAGE_NAME", "course-dbt:1.10.2")
COURSE_NETWORK = os.getenv("COURSE_NETWORK", "data-engineering-course")

DBT_ENVIRONMENT = {
    "DBT_PROFILES_DIR": "/usr/app/dbt",
    "DBT_CLICKHOUSE_HOST": os.getenv("DBT_CLICKHOUSE_HOST", "clickhouse"),
    "DBT_CLICKHOUSE_PORT": os.getenv("DBT_CLICKHOUSE_PORT", "8123"),
    "DBT_CLICKHOUSE_DB": os.getenv("CLICKHOUSE_DB", "analytics"),
    "DBT_CLICKHOUSE_USER": os.getenv("CLICKHOUSE_USER", "course"),
    "DBT_LOG_PATH": "/tmp/dbt/logs",
    "DBT_TARGET_PATH": "/tmp/dbt/target",
}
DBT_PRIVATE_ENVIRONMENT = {
    "DBT_CLICKHOUSE_PASSWORD": os.getenv("CLICKHOUSE_PASSWORD", "course_password"),
}

DBT_PROJECT_HOST_PATH = os.getenv("DBT_PROJECT_HOST_PATH", "").strip() or require_host_path(
    "projects", "dbt"
)
DBT_PROJECT_MOUNT = Mount(
    source=DBT_PROJECT_HOST_PATH,
    target="/usr/app/dbt",
    type="bind",
    read_only=True,
)


def make_dbt_task(
    *,
    task_id: str,
    dbt_arguments: list[str],
    retries: int,
    retry_delay: pendulum.Duration,
    execution_timeout: pendulum.Duration,
) -> DockerOperator:
    """Создаёт dbt-задачу с общей конфигурацией DockerOperator."""
    return DockerOperator(
        task_id=task_id,
        image=DBT_IMAGE,
        command=[
            *dbt_arguments,
            "--profiles-dir",
            "/usr/app/dbt",
            "--project-dir",
            "/usr/app/dbt",
        ],
        environment=DBT_ENVIRONMENT,
        private_environment=DBT_PRIVATE_ENVIRONMENT,
        docker_url="unix://var/run/docker.sock",
        network_mode=COURSE_NETWORK,
        mount_tmp_dir=False,
        mounts=[DBT_PROJECT_MOUNT],
        auto_remove="success",
        retries=retries,
        retry_delay=retry_delay,
        execution_timeout=execution_timeout,
    )

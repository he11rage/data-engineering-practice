from __future__ import annotations

import os

import pendulum
from docker.types import Mount

from airflow.sdk import DAG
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
    "DBT_CLICKHOUSE_PASSWORD": os.getenv("CLICKHOUSE_PASSWORD", "course_password"),
    "DBT_LOG_PATH": "/tmp/dbt/logs",
    "DBT_TARGET_PATH": "/tmp/dbt/target",
}
DBT_PROJECT_MOUNT = Mount(
    source=require_host_path("projects", "dbt"),
    target="/usr/app/dbt",
    type="bind",
    read_only=True,
)


with DAG(
    dag_id="dbt_clickhouse_pipeline",
    description="Проверяет соединение dbt с ClickHouse и собирает модель практики.",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["course", "dbt", "clickhouse"],
) as dag:
    dbt_debug = DockerOperator(
        task_id="dbt_debug",
        image=DBT_IMAGE,
        command=["debug", "--profiles-dir", "/usr/app/dbt", "--project-dir", "/usr/app/dbt"],
        environment=DBT_ENVIRONMENT,
        docker_url="unix://var/run/docker.sock",
        network_mode=COURSE_NETWORK,
        mount_tmp_dir=False,
        mounts=[DBT_PROJECT_MOUNT],
        auto_remove="success",
    )

    dbt_build = DockerOperator(
        task_id="dbt_build",
        image=DBT_IMAGE,
        command=["build", "--profiles-dir", "/usr/app/dbt", "--project-dir", "/usr/app/dbt"],
        environment=DBT_ENVIRONMENT,
        docker_url="unix://var/run/docker.sock",
        network_mode=COURSE_NETWORK,
        mount_tmp_dir=False,
        mounts=[DBT_PROJECT_MOUNT],
        auto_remove="success",
    )

    dbt_debug >> dbt_build

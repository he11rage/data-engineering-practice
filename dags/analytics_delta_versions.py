from __future__ import annotations

import os

import pendulum
from docker.types import Mount

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG

from course_paths import require_host_path


SPARK_IMAGE = os.getenv("SPARK_IMAGE_NAME", "course-spark:3.5.5")
COURSE_NETWORK = os.getenv("COURSE_NETWORK", "data-engineering-course")
SPARK_PROJECT_HOST_PATH = os.getenv("SPARK_JOBS_HOST_PATH", "").strip() or require_host_path(
    "projects", "spark"
)


with DAG(
    dag_id="analytics_delta_versions",
    description="Показывает историю Delta и сравнивает выбранную версию с актуальной.",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_tasks=1,
    tags=["course", "spark", "delta", "history"],
) as dag:
    analytics_delta_versions = DockerOperator(
        task_id="analytics_delta_versions",
        image=SPARK_IMAGE,
        command=[
            "/opt/spark/bin/spark-submit",
            "--driver-java-options",
            "-Dlog4j.configurationFile=file:/opt/course/jobs/analytics/log4j2-warn.properties",
            "--master",
            "local[*]",
            "--driver-memory",
            "1g",
            "/opt/course/jobs/analytics/analytics_delta_versions.py",
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode=COURSE_NETWORK,
        environment={
            "S3_CRU_KEY": os.getenv("S3_CRU_KEY", ""),
            "S3_CRU_SECRET_KEY": os.getenv("S3_CRU_SECRET_KEY", ""),
            "S3_CRU_DEFAULT_REGION_NAME": os.getenv(
                "S3_CRU_DEFAULT_REGION_NAME", ""
            ),
            "S3_CRU_ENDPOINT": os.getenv("S3_CRU_ENDPOINT", ""),
            "PYTHONPATH": "/opt/course/jobs",
        },
        mount_tmp_dir=False,
        mounts=[
            Mount(
                source=SPARK_PROJECT_HOST_PATH,
                target="/opt/course/jobs",
                type="bind",
                read_only=True,
            )
        ],
        user="0:0",
        auto_remove="success",
        cpus=1.0,
        mem_limit="2g",
        retries=0,
        execution_timeout=pendulum.duration(minutes=10),
    )

from __future__ import annotations

import os

import pendulum
from docker.types import Mount

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG

from course_paths import require_host_path


SPARK_IMAGE = os.getenv("SPARK_IMAGE_NAME", "course-spark:3.5.5")
SPARK_CORE_VOLUME = os.getenv(
    "SPARK_CORE_VOLUME", "data-engineering-course-spark-core-data"
)
COURSE_NETWORK = os.getenv("COURSE_NETWORK", "data-engineering-course")
CORE_INPUT_PATH = os.getenv("CORE_INPUT_PATH", "/opt/course/input/customer.parquet")
CORE_OUTPUT_PATH = os.getenv("CORE_OUTPUT_PATH", "/opt/course/output/customer")
SPARK_PROJECT_HOST_PATH = require_host_path("projects", "spark")
COURSE_INPUT_HOST_PATH = require_host_path("data", "input")


with DAG(
    dag_id="spark_customer_core",
    description="Преобразует customer из JSON/Parquet в типизированную Delta-таблицу core.",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["course", "spark", "core", "delta"],
) as dag:
    load_customer_core = DockerOperator(
        task_id="load_customer_core",
        image=SPARK_IMAGE,
        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[*]",
            "--driver-memory",
            "1g",
            "/opt/course/jobs/customer_core.py",
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode=COURSE_NETWORK,
        environment={
            "CORE_INPUT_PATH": CORE_INPUT_PATH,
            "CORE_OUTPUT_PATH": CORE_OUTPUT_PATH,
        },
        mount_tmp_dir=False,
        mounts=[
            Mount(
                source=SPARK_CORE_VOLUME,
                target="/opt/course/output",
                type="volume",
            ),
            Mount(
                source=SPARK_PROJECT_HOST_PATH,
                target="/opt/course/jobs",
                type="bind",
                read_only=True,
            ),
            Mount(
                source=COURSE_INPUT_HOST_PATH,
                target="/opt/course/input",
                type="bind",
                read_only=True,
            ),
        ],
        user="0:0",
        auto_remove="success",
    )

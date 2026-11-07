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
COURSE_INPUT_HOST_PATH = require_host_path("data", "input")

SPARK_ENV = {
    "S3_CRU_KEY": os.getenv("S3_CRU_KEY", ""),
    "S3_CRU_SECRET_KEY": os.getenv("S3_CRU_SECRET_KEY", ""),
    "S3_CRU_DEFAULT_REGION_NAME": os.getenv("S3_CRU_DEFAULT_REGION_NAME", ""),
    "S3_CRU_ENDPOINT": os.getenv("S3_CRU_ENDPOINT", ""),
    "PYTHONPATH": "/opt/course/jobs",
}

PROJECT_MOUNT = Mount(
    source=SPARK_PROJECT_HOST_PATH,
    target="/opt/course/jobs",
    type="bind",
    read_only=True,
)

INPUT_MOUNT = Mount(
    source=COURSE_INPUT_HOST_PATH,
    target="/opt/course/input",
    type="bind",
    read_only=True,
)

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

PARQUET_CORE_TABLES = [
    "customer",
    "inventory",
    "rental",
    "payment",
]

# Ресурсы задаются отдельно для каждой таблицы. Значения можно менять,
# не затрагивая код преобразований или соседние задачи.
CORE_RESOURCES = {
    "actor": {"cpus": 1.0, "mem_limit": "2g", "driver_memory": "1g"},
    "address": {"cpus": 1.0, "mem_limit": "2g", "driver_memory": "1g"},
    "category": {"cpus": 0.5, "mem_limit": "2g", "driver_memory": "1g"},
    "city": {"cpus": 1.0, "mem_limit": "2g", "driver_memory": "1g"},
    "country": {"cpus": 0.5, "mem_limit": "2g", "driver_memory": "1g"},
    "film": {"cpus": 1.5, "mem_limit": "3g", "driver_memory": "2g"},
    "film_actor": {"cpus": 1.0, "mem_limit": "2g", "driver_memory": "1g"},
    "language": {"cpus": 0.5, "mem_limit": "2g", "driver_memory": "1g"},
    "staff": {"cpus": 0.5, "mem_limit": "2g", "driver_memory": "1g"},
    "store": {"cpus": 0.5, "mem_limit": "2g", "driver_memory": "1g"},
    "customer": {"cpus": 1.0, "mem_limit": "2g", "driver_memory": "1g"},
    "inventory": {"cpus": 1.0, "mem_limit": "2g", "driver_memory": "1g"},
    "rental": {"cpus": 1.5, "mem_limit": "3g", "driver_memory": "2g"},
    "payment": {"cpus": 1.5, "mem_limit": "3g", "driver_memory": "2g"},
}


def make_core_task(table_name: str) -> DockerOperator:
    resources = CORE_RESOURCES[table_name]

    return DockerOperator(
        task_id=f"core_{table_name}",
        image=SPARK_IMAGE,
        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[*]",
            "--driver-memory",
            resources["driver_memory"],
            f"/opt/course/jobs/core/core_{table_name}.py",
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode=COURSE_NETWORK,
        environment=SPARK_ENV,
        mount_tmp_dir=False,
        mounts=[PROJECT_MOUNT, INPUT_MOUNT],
        user="0:0",
        auto_remove="success",
        cpus=resources["cpus"],
        mem_limit=resources["mem_limit"],
        retries=1,
        retry_delay=pendulum.duration(minutes=1),
        execution_timeout=pendulum.duration(minutes=20),
    )


with DAG(
    dag_id="sakila_lakehouse",
    description="Загружает Sakila в слои raw и core учебного lakehouse.",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_tasks=1,
    tags=["course", "spark", "delta", "s3", "sakila"],
) as dag:
    raw_sakila = DockerOperator(
        task_id="raw_sakila",
        image=SPARK_IMAGE,
        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[*]",
            "--driver-memory",
            "2g",
            "--jars",
            "/opt/course/input/sqlite-jdbc-3.45.1.0.jar",
            "/opt/course/jobs/raw/raw_sakila.py",
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode=COURSE_NETWORK,
        environment=SPARK_ENV,
        mount_tmp_dir=False,
        mounts=[PROJECT_MOUNT, INPUT_MOUNT],
        user="0:0",
        auto_remove="success",
        cpus=1.5,
        mem_limit="3g",
        retries=1,
        retry_delay=pendulum.duration(minutes=1),
        execution_timeout=pendulum.duration(minutes=30),
    )

    core_tasks = {
        table_name: make_core_task(table_name)
        for table_name in RAW_CORE_TABLES + PARQUET_CORE_TABLES
    }

    core_validate = DockerOperator(
        task_id="core_validate",
        image=SPARK_IMAGE,
        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[*]",
            "--driver-memory",
            "2g",
            "/opt/course/jobs/core/core_validate.py",
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode=COURSE_NETWORK,
        environment=SPARK_ENV,
        mount_tmp_dir=False,
        mounts=[PROJECT_MOUNT, INPUT_MOUNT],
        user="0:0",
        auto_remove="success",
        cpus=1.0,
        mem_limit="3g",
        retries=0,
        execution_timeout=pendulum.duration(minutes=20),
    )

    previous_task = raw_sakila
    for table_name in RAW_CORE_TABLES + PARQUET_CORE_TABLES:
        previous_task >> core_tasks[table_name]
        previous_task = core_tasks[table_name]

    previous_task >> core_validate

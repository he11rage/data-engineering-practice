from __future__ import annotations

import os

import pendulum
from docker.types import Mount

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG

from course_paths import require_host_path


SPARK_IMAGE = os.getenv("SPARK_IMAGE_NAME", "course-spark:3.5.5")
COURSE_NETWORK = os.getenv("COURSE_NETWORK", "data-engineering-course")
SPARK_PROJECT_HOST_PATH = require_host_path("projects", "spark")


with DAG(
    dag_id="spark_s3_write_test",
    description="Записывает тестовый Parquet в Cloud.ru S3 и читает его обратно.",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["course", "spark", "s3", "test"],
) as dag:
    write_s3_test = DockerOperator(
        task_id="write_s3_test",
        image=SPARK_IMAGE,
        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[*]",
            "--driver-memory",
            "1g",
            "/opt/course/jobs/s3_write_test.py",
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
    )

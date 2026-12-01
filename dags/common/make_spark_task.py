from __future__ import annotations

import math
import os

import pendulum
from docker.types import Mount

from airflow.providers.docker.operators.docker import DockerOperator

from course_paths import require_host_path
from common.course_variables import get_s3_private_environment


SPARK_IMAGE = os.getenv("SPARK_IMAGE_NAME", "course-spark:3.5.5")
COURSE_NETWORK = os.getenv("COURSE_NETWORK", "data-engineering-course")
SPARK_PROJECT_HOST_PATH = os.getenv("SPARK_JOBS_HOST_PATH", "").strip() or require_host_path(
    "projects", "spark"
)
COURSE_INPUT_HOST_PATH = require_host_path("data", "input")

SPARK_ENV = {"PYTHONPATH": "/opt/course/jobs"}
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

def make_spark_task(
    *,
    task_id: str,
    application: str,
    driver_memory: str,
    cpus: float,
    mem_limit: str,
    retries: int,
    execution_timeout: pendulum.Duration,
    extra_submit_arguments: list[str] | None = None,
    outlets=None,
) -> DockerOperator:
    """Создаёт Spark-задачу; cpus задаёт shares и число локальных потоков."""
    # DockerOperator преобразует cpus в относительные CPU shares, поэтому
    # отдельно ограничиваем параллелизм Spark через local[N].
    spark_threads = max(1, math.ceil(cpus))
    command = [
        "/opt/spark/bin/spark-submit",
        "--master",
        f"local[{spark_threads}]",
        "--driver-memory",
        driver_memory,
        *(extra_submit_arguments or []),
        application,
    ]

    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        command=command,
        docker_url="unix://var/run/docker.sock",
        network_mode=COURSE_NETWORK,
        environment=SPARK_ENV,
        private_environment=get_s3_private_environment(),
        mount_tmp_dir=False,
        mounts=[PROJECT_MOUNT, INPUT_MOUNT],
        user="0:0",
        auto_remove="success",
        cpus=cpus,
        mem_limit=mem_limit,
        retries=retries,
        retry_delay=pendulum.duration(minutes=1),
        execution_timeout=execution_timeout,
        outlets=outlets or [],
    )


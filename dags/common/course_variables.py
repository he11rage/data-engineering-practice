from __future__ import annotations

import os
from functools import lru_cache

from airflow.sdk import Variable


S3_VARIABLES = {
    "S3_CRU_KEY": "course_s3_key",
    "S3_CRU_SECRET_KEY": "course_s3_secret_key",
    "S3_CRU_DEFAULT_REGION_NAME": "course_s3_region",
    "S3_CRU_ENDPOINT": "course_s3_endpoint",
}


@lru_cache(maxsize=1)
def get_s3_private_environment() -> dict[str, str]:
    """Читает общие S3-настройки Airflow с fallback на окружение стенда."""
    private_environment = {
        environment_name: Variable.get(
            variable_name,
            default=os.getenv(environment_name, ""),
        )
        for environment_name, variable_name in S3_VARIABLES.items()
    }

    missing_variables = [
        S3_VARIABLES[environment_name]
        for environment_name, value in private_environment.items()
        if not value or not value.strip()
    ]
    if missing_variables:
        missing_names = ", ".join(missing_variables)
        raise ValueError(
            "Не заполнены общие S3-настройки. Создайте Airflow Variables: "
            f"{missing_names}"
        )

    return private_environment


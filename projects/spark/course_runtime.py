from __future__ import annotations

import os
from urllib.parse import urlsplit

from pyspark.sql import SparkSession


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Не задана переменная {name} в infrastructure/.env")
    return value


def create_spark(app_name: str) -> SparkSession:
    endpoint = urlsplit(required_env("S3_CRU_ENDPOINT").rstrip("/"))
    if endpoint.scheme not in {"http", "https"} or not endpoint.hostname:
        raise RuntimeError("S3_CRU_ENDPOINT должен быть URL, например https://s3.cloud.ru")

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.delta.logStore.class",
            "org.apache.spark.sql.delta.storage.S3SingleDriverLogStore",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.access.key", required_env("S3_CRU_KEY"))
        .config("spark.hadoop.fs.s3a.secret.key", required_env("S3_CRU_SECRET_KEY"))
        .config("spark.hadoop.fs.s3a.endpoint", endpoint.netloc)
        .config(
            "spark.hadoop.fs.s3a.endpoint.region",
            required_env("S3_CRU_DEFAULT_REGION_NAME"),
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            str(endpoint.scheme == "https").lower(),
        )
        .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
        .getOrCreate()
    )

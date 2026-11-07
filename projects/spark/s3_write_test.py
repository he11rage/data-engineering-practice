from __future__ import annotations

import os
from urllib.parse import urlsplit

from pyspark.sql import SparkSession


BUCKET = "de-course-bucket"
PREFIX = "test/codex_df"
TARGET_URI = f"s3a://{BUCKET}/{PREFIX}"


def required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(
            f"Не задана переменная окружения {name}. "
            "Проверьте infrastructure/.env и environment в Docker Compose."
        )
    return value


def main() -> None:
    access_key = required_env("S3_CRU_KEY")
    secret_key = required_env("S3_CRU_SECRET_KEY")
    region = required_env("S3_CRU_DEFAULT_REGION_NAME")
    endpoint = required_env("S3_CRU_ENDPOINT").rstrip("/")

    parsed_endpoint = urlsplit(endpoint)
    if parsed_endpoint.scheme not in ("https", "http") or not parsed_endpoint.hostname:
        raise ValueError(
            "S3_CRU_ENDPOINT должен быть URL, например https://s3.example.ru"
        )

    endpoint_host = parsed_endpoint.netloc
    use_ssl = parsed_endpoint.scheme == "https"

    spark = (
        SparkSession.builder
        .appName("cloudru-s3-write-test")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint_host)
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(use_ssl).lower())
        .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
        .getOrCreate()
    )

    del access_key, secret_key
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"Spark version: {spark.version}")
        print(f"Целевой путь: {TARGET_URI}")

        target_path = spark._jvm.org.apache.hadoop.fs.Path(TARGET_URI)
        target_fs = target_path.getFileSystem(spark._jsc.hadoopConfiguration())
        rows = [
            (1, "alpha", 10.5),
            (2, "beta", 20.0),
            (3, "gamma", 30.25),
        ]
        source_df = spark.createDataFrame(rows, ["id", "name", "value"])
        source_df.coalesce(1).write.mode("overwrite").parquet(TARGET_URI)
        print(f"Запись с overwrite завершена: {TARGET_URI}")

        result_df = spark.read.parquet(TARGET_URI).orderBy("id")
        actual = [(row.id, row.name, float(row.value)) for row in result_df.collect()]
        if actual != rows:
            raise AssertionError(
                f"Прочитанные данные отличаются. Ожидалось: {rows}; получено: {actual}"
            )

        result_df.show(truncate=False)
        objects = sorted(
            item.getPath().getName() for item in target_fs.listStatus(target_path)
        )
        print("Объекты в S3:", objects)
        print("Проверка записи и чтения прошла успешно.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

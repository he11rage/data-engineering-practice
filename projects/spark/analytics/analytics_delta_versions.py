import logging

from course_runtime import create_spark


# TODO 1. После просмотра истории выберите путь таблицы и существующую старую версию.
TABLE_PATH = "s3a://de-course-bucket/core/payment"
VERSION_TO_READ = 0


logging.basicConfig(
    level=logging.WARNING,
    format="[COURSE] %(levelname)s %(message)s",
)
logger = logging.getLogger("analytics-delta-versions")


spark = create_spark("analytics-delta-versions")
spark.sparkContext.setLogLevel("WARN")
table_path = TABLE_PATH

try:
    logger.warning("Таблица Delta: %s", table_path)
    logger.warning("История операций:")

    history = spark.sql(f"DESCRIBE HISTORY delta.`{table_path}`")
    history.select(
        "version",
        "timestamp",
        "operation",
        "operationParameters",
        "operationMetrics",
    ).orderBy("version", ascending=False).show(truncate=False)

    historical = (
        spark.read.format("delta")
        .option("versionAsOf", VERSION_TO_READ)
        .load(table_path)
    )
    latest = spark.read.format("delta").load(table_path)

    logger.warning("Метрики snapshot версии %s:", VERSION_TO_READ)
    historical.selectExpr(
        f"'{VERSION_TO_READ}' AS snapshot",
        "count(*) AS rows",
    ).show()

    logger.warning("Метрики актуального snapshot:")
    latest.selectExpr(
        "'latest' AS snapshot",
        "count(*) AS rows",
    ).show()

    # TODO 2. Добавьте сравнение изменявшейся бизнес-колонки или выбранного ключа.
    logger.warning("Добавьте предметное сравнение в TODO 2")
finally:
    spark.stop()

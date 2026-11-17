import logging

from course_runtime import create_spark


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

    logger.warning("Предметное сравнение версий (Бизнес-ключ: PaymentId, Колонка: Amount):")
    
    # 1. Новые строки (есть в latest, но нет в historical)
    new_rows = latest.join(historical, on="PaymentId", how="left_anti")
    logger.warning("Добавленные строки в актуальной версии:")
    new_rows.show(truncate=False)
    
    # 2. Удаленные строки (были в historical, но пропали в latest)
    deleted_rows = historical.join(latest, on="PaymentId", how="left_anti")
    logger.warning("Удаленные строки в актуальной версии:")
    deleted_rows.show(truncate=False)
    
    changed_rows = latest.alias("l").join(
        historical.alias("h"), 
        on="PaymentId", 
        how="inner"
    ).filter("l.Amount != h.Amount")
    
    logger.warning("Строки с изменившейся суммой (Amount):")
    
    from pyspark.sql import functions as F
    
    changed_rows.select(
        "PaymentId", 
        F.col("h.Amount").alias("old_Amount"), 
        F.col("l.Amount").alias("new_Amount")
    ).show(truncate=False)
finally:
    spark.stop()

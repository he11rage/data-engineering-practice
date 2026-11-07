from __future__ import annotations

import json
import os

from pyspark.sql import SparkSession, functions as F, types as T


INPUT_PATH = os.getenv("CORE_INPUT_PATH", "/opt/course/input/customer.parquet")
OUTPUT_PATH = os.getenv("CORE_OUTPUT_PATH", "/opt/course/output/customer")
EXPECTED_ROW_COUNT = 599

JSON_SCHEMA = T.StructType(
    [
        T.StructField("customer_id", T.IntegerType()),
        T.StructField("store_id", T.IntegerType()),
        T.StructField("first_name", T.StringType()),
        T.StructField("last_name", T.StringType()),
        T.StructField("email", T.StringType()),
        T.StructField("address_id", T.IntegerType()),
        T.StructField("active", T.StringType()),
        T.StructField("create_date", T.StringType()),
        T.StructField("last_update", T.StringType()),
    ]
)

EXPECTED_FIELDS = [
    ("CustomerId", "int"),
    ("StoreId", "int"),
    ("FirstName", "string"),
    ("LastName", "string"),
    ("Email", "string"),
    ("AddressId", "int"),
    ("Active", "boolean"),
    ("CreateDate", "timestamp"),
    ("LastUpdate", "timestamp"),
    ("ReportDate", "date"),
    ("Ver", "int"),
]


def create_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("course-customer-core")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def build_customer_core(spark: SparkSession):
    raw = spark.read.parquet(INPUT_PATH)
    parsed = raw.withColumn("json", F.from_json("data", JSON_SCHEMA))

    version = F.unix_timestamp(F.current_timestamp()).cast("int")
    return parsed.select(
        F.col("json.customer_id").alias("CustomerId"),
        F.col("json.store_id").alias("StoreId"),
        F.initcap(F.col("json.first_name")).alias("FirstName"),
        F.initcap(F.col("json.last_name")).alias("LastName"),
        F.col("json.email").alias("Email"),
        F.col("json.address_id").alias("AddressId"),
        F.when(F.lower(F.col("json.active")).isin("1", "true", "t", "yes"), True)
        .when(F.lower(F.col("json.active")).isin("0", "false", "f", "no"), False)
        .otherwise(F.lit(None).cast("boolean"))
        .alias("Active"),
        F.to_timestamp(F.col("json.create_date")).alias("CreateDate"),
        F.to_timestamp(F.col("json.last_update")).alias("LastUpdate"),
        F.col("reportDate").cast("date").alias("ReportDate"),
        version.alias("Ver"),
    )


def validate(df) -> None:
    row_count = df.count()
    if row_count != EXPECTED_ROW_COUNT:
        raise ValueError(f"Expected {EXPECTED_ROW_COUNT} rows, got {row_count}")

    actual_fields = [(field.name, field.dataType.simpleString()) for field in df.schema]
    if actual_fields != EXPECTED_FIELDS:
        raise ValueError(f"Unexpected schema: {df.schema.simpleString()}")

    duplicate_count = (
        df.groupBy("CustomerId").count().where(F.col("count") > 1).count()
    )
    if duplicate_count:
        raise ValueError(f"Found {duplicate_count} duplicate CustomerId values")

    required = ["CustomerId", "StoreId", "FirstName", "LastName", "AddressId", "Active", "CreateDate", "LastUpdate", "ReportDate"]
    invalid_count = df.where(
        F.greatest(*[F.col(name).isNull().cast("int") for name in required]) == 1
    ).count()
    if invalid_count:
        raise ValueError(f"Found {invalid_count} rows with invalid required values")


def path_exists(spark: SparkSession, path: str) -> bool:
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return filesystem.exists(hadoop_path)


def main() -> None:
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        customer = build_customer_core(spark).cache()
        validate(customer)

        customer.write.format("delta").mode("overwrite").save(OUTPUT_PATH)
        saved = spark.read.format("delta").load(OUTPUT_PATH)
        validate(saved)

        delta_log_exists = path_exists(spark, f"{OUTPUT_PATH.rstrip('/')}/_delta_log")

        result = {
            "status": "success",
            "table": "customer",
            "format": "delta",
            "rows": saved.count(),
            "output": OUTPUT_PATH,
            "delta_log_exists": delta_log_exists,
        }
        if not result["delta_log_exists"]:
            raise RuntimeError("Delta transaction log was not created")
        print("CORE_LOAD_RESULT=" + json.dumps(result, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

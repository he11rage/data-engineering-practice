"""Формирование Core-таблицы rental."""

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from course_runtime import create_spark


TABLE_NAME = "rental"
OUTPUT_PATH = "s3a://de-course-bucket/core/rental"


def build_core(spark: SparkSession, source: DataFrame) -> DataFrame:
    source.createOrReplaceTempView("source_rental")

    # TODO. Перенесите преобразование этой таблицы из практики 3.
    #
    # Если вы использовали DataFrame API:
    # result = source.select(...).withColumn(...)
    #
    # Если вы использовали Spark SQL:
    # result = spark.sql("SELECT ... FROM source_rental")
    #
    # return result
    
    df = spark.table('source_rental')
    json_str = df.select("data").first()[0]

    schema = spark.sql(f"SELECT schema_of_json('{json_str}')").first()[0]

    df = df.withColumn("data", F.from_json(F.col('data'), schema))\
               .select('data.*', 'reportDate')
    
    ddl_schema = T._parse_datatype_string('''
                                    RentalId INT,
                                    InventoryId INT,
                                    CustomerId INT,
                                    StaffId INT,
                                    RentalDate TIMESTAMP,
                                    ReturnDate TIMESTAMP,
                                    LastUpdate TIMESTAMP,
                                    ReportDate DATE,
                                    Ver INT''')
    
    new_cols = [''.join(word.capitalize() for word in col.split('_')) for col in df.columns]
    
    df = df.toDF(*new_cols)
    
    df = df.withColumns(
        {
            'LastUpdate': F.current_timestamp(),
            'Ver': F.unix_timestamp().cast('int')
        }
    )
    
    df = df.select([F.col(field.name).cast(field.dataType) for field in ddl_schema])
    
    return df


def main() -> None:
    spark = create_spark("core-rental")
    spark.sparkContext.setLogLevel("WARN")

    try:
        source = spark.read.parquet(
            "/opt/course/input/rental.parquet"
        )
        result = build_core(spark, source)

        (
            result.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(OUTPUT_PATH)
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

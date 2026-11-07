"""Формирование Core-таблицы customer."""

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from course_runtime import create_spark


TABLE_NAME = "customer"
OUTPUT_PATH = "s3a://de-course-bucket/core/customer"


def build_core(spark: SparkSession, source: DataFrame) -> DataFrame:
    source.createOrReplaceTempView("source_customer")

    # TODO. Перенесите преобразование этой таблицы из практики 3.
    #
    # Если вы использовали DataFrame API:
    # result = source.select(...).withColumn(...)
    #
    # Если вы использовали Spark SQL:
    # result = spark.sql("SELECT ... FROM source_customer")
    #
    # return result
    
    df = spark.table('source_customer')
    json_str = df.select("data").first()[0]

    schema = spark.sql(f"SELECT schema_of_json('{json_str}')").first()[0]

    df = df.withColumn("data", F.from_json(F.col('data'), schema))\
               .select('data.*', 'reportDate')
    
    ddl_schema = T._parse_datatype_string('''CustomerId INT,
                                    StoreId INT,
                                    FirstName STRING,
                                    LastName STRING,
                                    Email STRING,
                                    AddressId INT,
                                    Active BOOLEAN,
                                    CreateDate TIMESTAMP,
                                    LastUpdate TIMESTAMP,
                                    ReportDate DATE,
                                    Ver INT''')
    
    new_cols = [''.join(word.capitalize() for word in col.split('_')) for col in df.columns]
    
    df = df.toDF(*new_cols)
    
    df = df.withColumns(
        {
            'FirstName': F.initcap(F.col('FirstName')),
            'LastName': F.initcap(F.col('LastName')),
            'LastUpdate': F.current_timestamp(),
            'Ver': F.unix_timestamp().cast('int')
        }
    )
    
    df = df.select([F.col(field.name).cast(field.dataType) for field in ddl_schema])
    
    return df
    
 


def main() -> None:
    spark = create_spark("core-customer")
    spark.sparkContext.setLogLevel("WARN")

    try:
        source = spark.read.parquet(
            "/opt/course/input/customer.parquet"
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

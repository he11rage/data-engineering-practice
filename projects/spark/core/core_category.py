"""Формирование Core-таблицы category."""

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from course_runtime import create_spark


TABLE_NAME = "category"
OUTPUT_PATH = "s3a://de-course-bucket/core/category"
INPUT_PATH = "s3a://de-course-bucket/raw/category"


def build_core(spark: SparkSession, source: DataFrame) -> DataFrame:
    source.createOrReplaceTempView("raw_category")

    # TODO. Перенесите преобразование этой таблицы из практики 2.
    #
    # Если вы использовали DataFrame API:
    # result = source.select(...).withColumn(...)
    #
    # Если вы использовали Spark SQL:
    # result = spark.sql("SELECT ... FROM raw_category")
    #
    # return result
    
    ddl_schema = T._parse_datatype_string('CategoryId INT,Name STRING,LastUpdate TIMESTAMP,Ver INT')
    
    df = spark.table('raw_category')
    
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
    spark = create_spark("core-category")
    spark.sparkContext.setLogLevel("WARN")

    try:
        source = (
            spark.read.format("delta")
            .load(INPUT_PATH)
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

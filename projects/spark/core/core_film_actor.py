"""Формирование Core-таблицы film_actor."""

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from course_runtime import create_spark


TABLE_NAME = "film_actor"
OUTPUT_PATH = "s3a://de-course-bucket/core/film_actor"
INPUT_PATH = "s3a://de-course-bucket/raw/film_actor"


def build_core(spark: SparkSession, source: DataFrame) -> DataFrame:
    source.createOrReplaceTempView("raw_film_actor")

    # TODO. Перенесите преобразование этой таблицы из практики 2.
    #
    # Если вы использовали DataFrame API:
    # result = source.select(...).withColumn(...)
    #
    # Если вы использовали Spark SQL:
    # result = spark.sql("SELECT ... FROM raw_film_actor")
    #
    # return result
    
    ddl_schema = T._parse_datatype_string('ActorId INT,FilmId INT,LastUpdate TIMESTAMP,Ver INT')
        
    df = spark.table('raw_film_actor')
    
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
    spark = create_spark("core-film_actor")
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

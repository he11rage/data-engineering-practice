"""Загрузка таблиц Sakila из SQLite в Raw-слой."""

from pyspark.sql import DataFrame, SparkSession

from course_runtime import create_spark


SQLITE_PATH = "/opt/course/input/sakila.db"

TABLES = [
    "actor",
    "address",
    "category",
    "city",
    "country",
    "film",
    "film_actor",
    "language",
    "staff",
    "store",
]

OUTPUT_PATHS = {
    "actor": "s3a://de-course-bucket/raw/actor",
    "address": "s3a://de-course-bucket/raw/address",
    "category": "s3a://de-course-bucket/raw/category",
    "city": "s3a://de-course-bucket/raw/city",
    "country": "s3a://de-course-bucket/raw/country",
    "film": "s3a://de-course-bucket/raw/film",
    "film_actor": "s3a://de-course-bucket/raw/film_actor",
    "language": "s3a://de-course-bucket/raw/language",
    "staff": "s3a://de-course-bucket/raw/staff",
    "store": "s3a://de-course-bucket/raw/store",
}


def read_sqlite_table(spark: SparkSession, table_name: str) -> DataFrame:
    
    reader = spark.read\
            .format('jdbc')\
            .option('driver', 'org.sqlite.JDBC')\
            .option('url', 'jdbc:sqlite:' + SQLITE_PATH)\
            .option('dbtable', table_name)
            
    if table_name == 'film':
        reader = reader.option('customSchema', 'description STRING')
    
    
    table = reader.load()
    
    return table


def main() -> None:
    spark = create_spark("sakila-load-raw")
    spark.sparkContext.setLogLevel("WARN")

    try:
        for table_name in TABLES:
            table = read_sqlite_table(spark, table_name)
            output_path = OUTPUT_PATHS[table_name]

            print(f"Записываем {table_name} в {output_path}")
            table.write.format("delta").mode("overwrite").save(output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

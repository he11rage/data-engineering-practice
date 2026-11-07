"""Проверяет результат переноса Core-слоя, не раскрывая решение задания."""

from pyspark.sql import functions as F

from course_runtime import create_spark


EXPECTED = {
    "actor": (200, "ActorId INT,FirstName STRING,LastName STRING,LastUpdate TIMESTAMP,Ver INT", ["ActorId"]),
    "address": (603, "AddressId INT,Address STRING,District STRING,CityId INT,PostalCode STRING,Phone STRING,LastUpdate TIMESTAMP,Ver INT", ["AddressId"]),
    "category": (16, "CategoryId INT,Name STRING,LastUpdate TIMESTAMP,Ver INT", ["CategoryId"]),
    "city": (600, "CityId INT,City STRING,CountryId INT,LastUpdate TIMESTAMP,Ver INT", ["CityId"]),
    "country": (109, "CountryId INT,Country STRING,LastUpdate TIMESTAMP,Ver INT", ["CountryId"]),
    "film": (1000, "FilmId INT,Title STRING,Description STRING,ReleaseYear INT,LanguageId INT,OriginalLanguageId INT,RentalDuration INT,RentalRate DECIMAL(4,2),Length INT,ReplacementCost DECIMAL(5,2),Rating STRING,SpecialFeatures ARRAY<STRING>,LastUpdate TIMESTAMP,Ver INT", ["FilmId"]),
    "film_actor": (5462, "ActorId INT,FilmId INT,LastUpdate TIMESTAMP,Ver INT", ["ActorId", "FilmId"]),
    "language": (6, "LanguageId INT,Name STRING,LastUpdate TIMESTAMP,Ver INT", ["LanguageId"]),
    "staff": (2, "StaffId INT,FirstName STRING,LastName STRING,AddressId INT,Email STRING,StoreId INT,Active INT,Username STRING,LastUpdate TIMESTAMP,Ver INT", ["StaffId"]),
    "store": (2, "StoreId INT,ManagerStaffId INT,AddressId INT,LastUpdate TIMESTAMP,Ver INT", ["StoreId"]),
    "customer": (599, "CustomerId INT,StoreId INT,FirstName STRING,LastName STRING,Email STRING,AddressId INT,Active BOOLEAN,CreateDate TIMESTAMP,LastUpdate TIMESTAMP,ReportDate DATE,Ver INT", ["CustomerId"]),
    "inventory": (4581, "InventoryId INT,FilmId INT,StoreId INT,LastUpdate TIMESTAMP,ReportDate DATE,Ver INT", ["InventoryId"]),
    "rental": (16044, "RentalId INT,InventoryId INT,CustomerId INT,StaffId INT,RentalDate TIMESTAMP,ReturnDate TIMESTAMP,LastUpdate TIMESTAMP,ReportDate DATE,Ver INT", ["RentalId"]),
    "payment": (16049, "PaymentId INT,CustomerId INT,StaffId INT,RentalId INT,Amount DECIMAL(10,2),PaymentDate DATE,LastUpdate TIMESTAMP,ReportDate DATE,Ver INT", ["PaymentId"]),
}

CORE_PATHS = {
    "actor": "s3a://de-course-bucket/core/actor",
    "address": "s3a://de-course-bucket/core/address",
    "category": "s3a://de-course-bucket/core/category",
    "city": "s3a://de-course-bucket/core/city",
    "country": "s3a://de-course-bucket/core/country",
    "film": "s3a://de-course-bucket/core/film",
    "film_actor": "s3a://de-course-bucket/core/film_actor",
    "language": "s3a://de-course-bucket/core/language",
    "staff": "s3a://de-course-bucket/core/staff",
    "store": "s3a://de-course-bucket/core/store",
    "customer": "s3a://de-course-bucket/core/customer",
    "inventory": "s3a://de-course-bucket/core/inventory",
    "rental": "s3a://de-course-bucket/core/rental",
    "payment": "s3a://de-course-bucket/core/payment",
}


def main() -> None:
    spark = create_spark("sakila-validate-core")
    spark.sparkContext.setLogLevel("WARN")

    try:
        for table_name, (expected_rows, expected_schema, keys) in EXPECTED.items():
            table = spark.read.format("delta").load(CORE_PATHS[table_name])
            actual_schema = table._jdf.schema().toDDL()
            if actual_schema != expected_schema:
                raise RuntimeError(
                    f"{table_name}: схема не совпала. Получено: {actual_schema}"
                )

            actual_rows = table.count()
            if actual_rows != expected_rows:
                raise RuntimeError(
                    f"{table_name}: ожидалось {expected_rows} строк, получено {actual_rows}"
                )

            duplicates = (
                table.groupBy(*keys)
                .count()
                .where(F.col("count") > 1)
                .count()
            )
            if duplicates:
                raise RuntimeError(
                    f"{table_name}: найдено групп дублирующихся ключей: {duplicates}"
                )

            print(f"OK {table_name}: {actual_rows} строк")

        print("CORE_VALIDATION_RESULT=success")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

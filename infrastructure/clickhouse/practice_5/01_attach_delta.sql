-- Подключение Core-слоя Sakila из Cloud.ru S3.
-- URL указывает на корень Delta-таблицы с каталогом _delta_log.

CREATE DATABASE IF NOT EXISTS lake;

DROP TABLE IF EXISTS lake.actor;
CREATE TABLE lake.actor
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/actor/');

DROP TABLE IF EXISTS lake.address;
CREATE TABLE lake.address
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/address/');

DROP TABLE IF EXISTS lake.category;
CREATE TABLE lake.category
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/category/');

DROP TABLE IF EXISTS lake.city;
CREATE TABLE lake.city
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/city/');

DROP TABLE IF EXISTS lake.country;
CREATE TABLE lake.country
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/country/');

DROP TABLE IF EXISTS lake.film;
CREATE TABLE lake.film
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/film/');

DROP TABLE IF EXISTS lake.film_actor;
CREATE TABLE lake.film_actor
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/film_actor/');

DROP TABLE IF EXISTS lake.language;
CREATE TABLE lake.language
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/language/');

DROP TABLE IF EXISTS lake.staff;
CREATE TABLE lake.staff
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/staff/');

DROP TABLE IF EXISTS lake.store;
CREATE TABLE lake.store
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/store/');

DROP TABLE IF EXISTS lake.customer;
CREATE TABLE lake.customer
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/customer/');

DROP TABLE IF EXISTS lake.inventory;
CREATE TABLE lake.inventory
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/inventory/');

DROP TABLE IF EXISTS lake.rental;
CREATE TABLE lake.rental
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/rental/');

DROP TABLE IF EXISTS lake.payment;
CREATE TABLE lake.payment
ENGINE = DeltaLake(cloudru_s3, url = 'https://s3.cloud.ru/de-course-bucket/core/payment/');

SELECT name, engine
FROM system.tables
WHERE database = 'lake'
ORDER BY name;

SELECT *
FROM
(
    SELECT 'film' AS table_name, count() AS rows FROM lake.film
    UNION ALL
    SELECT 'inventory', count() FROM lake.inventory
    UNION ALL
    SELECT 'rental', count() FROM lake.rental
    UNION ALL
    SELECT 'payment', count() FROM lake.payment
)
ORDER BY table_name;

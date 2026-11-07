-- Особенности хранения и изменений в ClickHouse.
-- Скрипт выполняется после 01_attach_delta.sql.

CREATE DATABASE IF NOT EXISTS analytics;
SET join_use_nulls = 1;

-- Delta Lake хранит историю не в system.tables ClickHouse, а в JSON-файлах _delta_log.
-- Одна строка commitInfo соответствует одной версии таблицы.
SELECT
    toUInt64(replaceRegexpOne(_file, '\\.json$', '')) AS version,
    fromUnixTimestamp64Milli(
        toInt64(JSON_VALUE(line, '$.commitInfo.timestamp'))
    ) AS committed_at,
    JSON_VALUE(line, '$.commitInfo.operation') AS operation,
    JSON_VALUE(line, '$.commitInfo.operationParameters.mode') AS mode,
    JSON_VALUE(line, '$.commitInfo.operationMetrics.numOutputRows') AS output_rows
FROM s3(
    cloudru_s3,
    url = 'https://s3.cloud.ru/de-course-bucket/core/payment/_delta_log/*.json',
    format = 'LineAsString'
)
WHERE JSON_VALUE(line, '$.commitInfo.operation') != ''
ORDER BY version;

-- Time travel: чтение снимка версии 0 не меняет текущую Delta-таблицу.
SELECT
    count() AS payments_at_version_0,
    sum(Amount) AS revenue_at_version_0
FROM deltaLake(
    cloudru_s3,
    url = 'https://s3.cloud.ru/de-course-bucket/core/payment/'
)
SETTINGS delta_lake_snapshot_version = 0;

-- Без настройки версии ClickHouse читает последний доступный снимок.
SELECT
    count() AS payments_at_latest_version,
    sum(Amount) AS revenue_at_latest_version
FROM lake.payment;

-- Delta Lake остаётся источником истины, а MergeTree служит горячей витриной.
DROP TABLE IF EXISTS analytics.rental_sales;
CREATE TABLE analytics.rental_sales
(
    PaymentId Int32,
    PaymentDate Date,
    Amount Decimal(10, 2),
    RentalId Nullable(Int32),
    CustomerId Int32,
    StaffId Int32,
    InventoryId Nullable(Int32),
    StoreId Nullable(Int32),
    FilmId Nullable(Int32),
    Title Nullable(String),
    Rating Nullable(String),
    Ver Int32
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(PaymentDate)
ORDER BY (PaymentDate, PaymentId);

INSERT INTO analytics.rental_sales
SELECT
    p.PaymentId,
    p.PaymentDate,
    p.Amount,
    p.RentalId,
    p.CustomerId,
    p.StaffId,
    r.InventoryId,
    i.StoreId,
    i.FilmId,
    f.Title,
    f.Rating,
    p.Ver
FROM lake.payment AS p
LEFT JOIN lake.rental AS r ON p.RentalId = r.RentalId
LEFT JOIN lake.inventory AS i ON r.InventoryId = i.InventoryId
LEFT JOIN lake.film AS f ON i.FilmId = f.FilmId;

-- system.tables позволяет сопоставить движок, ключ сортировки и ключ партиционирования.
SELECT
    database,
    name,
    engine,
    partition_key,
    sorting_key,
    primary_key
FROM system.tables
WHERE database = 'analytics'
  AND name = 'rental_sales';

-- LEFT JOIN сохраняет пять платежей без RentalId.
SELECT
    count() AS payments,
    sum(Amount) AS revenue,
    countIf(RentalId IS NULL) AS payments_without_rental
FROM analytics.rental_sales;

-- Один INSERT создаёт новые неизменяемые parts, обычно по одному на партицию.
SELECT
    partition,
    name,
    level,
    rows,
    marks,
    data_version,
    formatReadableSize(bytes_on_disk) AS bytes_on_disk
FROM system.parts
WHERE database = 'analytics'
  AND table = 'rental_sales'
  AND active
ORDER BY partition, name;

-- Партиция может содержать несколько parts. Parts из разных партиций не объединяются.
SELECT
    partition,
    count() AS active_parts,
    sum(rows) AS rows,
    sum(marks) AS marks,
    formatReadableSize(sum(bytes_on_disk)) AS bytes_on_disk
FROM system.parts
WHERE database = 'analytics'
  AND table = 'rental_sales'
  AND active
GROUP BY partition
ORDER BY partition;

-- SYNTAX показывает нормализованный запрос после синтаксических преобразований.
EXPLAIN SYNTAX
SELECT sum(Amount)
FROM analytics.rental_sales
WHERE PaymentDate >= toDate('2005-07-01')
  AND PaymentDate < toDate('2005-08-01');

-- ESTIMATE оценивает число выбранных parts, строк и marks без полного выполнения.
EXPLAIN ESTIMATE
SELECT sum(Amount)
FROM analytics.rental_sales
WHERE PaymentDate >= toDate('2005-07-01')
  AND PaymentDate < toDate('2005-08-01');

-- indexes = 1 показывает, какие партиции, parts и гранулы можно пропустить.
EXPLAIN indexes = 1
SELECT sum(Amount)
FROM analytics.rental_sales
WHERE PaymentDate >= toDate('2005-07-01')
  AND PaymentDate < toDate('2005-08-01');

-- PIPELINE показывает физические преобразования и степень параллельности чтения.
EXPLAIN PIPELINE
SELECT sum(Amount)
FROM analytics.rental_sales
WHERE PaymentDate >= toDate('2005-07-01')
  AND PaymentDate < toDate('2005-08-01');

-- ORDER BY задаёт сортировку и разреженный индекс, но не запрещает дубли.
DROP TABLE IF EXISTS analytics.payment_versions_demo;
CREATE TABLE analytics.payment_versions_demo
(
    PaymentId Int32,
    Amount Decimal(10, 2),
    Version UInt32
)
ENGINE = ReplacingMergeTree(Version)
ORDER BY PaymentId;

INSERT INTO analytics.payment_versions_demo
SELECT PaymentId, Amount, 1
FROM lake.payment
WHERE PaymentId = 1;

INSERT INTO analytics.payment_versions_demo
SELECT PaymentId, Amount + toDecimal32(1, 2), 2
FROM lake.payment
WHERE PaymentId = 1;

-- До merge физически могут существовать обе версии.
SELECT *
FROM analytics.payment_versions_demo
ORDER BY Version;

-- FINAL даёт актуальное логическое состояние, не ожидая фонового merge.
SELECT *
FROM analytics.payment_versions_demo FINAL;

SELECT
    name,
    level,
    rows,
    data_version
FROM system.parts
WHERE database = 'analytics'
  AND table = 'payment_versions_demo'
  AND active
ORDER BY name;

-- Учебный принудительный merge. В рабочей системе OPTIMIZE FINAL без причины не применяют.
OPTIMIZE TABLE analytics.payment_versions_demo FINAL;

SELECT *
FROM analytics.payment_versions_demo
ORDER BY Version;

-- Мутация показывает отличие от построчного UPDATE в OLTP: ClickHouse переписывает part.
DROP TABLE IF EXISTS analytics.payment_mutation_demo;
CREATE TABLE analytics.payment_mutation_demo
(
    PaymentId Int32,
    Amount Decimal(10, 2)
)
ENGINE = MergeTree
ORDER BY PaymentId;

INSERT INTO analytics.payment_mutation_demo
SELECT PaymentId, Amount
FROM lake.payment
WHERE PaymentId <= 1000;

SET mutations_sync = 0;
ALTER TABLE analytics.payment_mutation_demo
UPDATE Amount = Amount + toDecimal32(1, 2)
WHERE PaymentId = 1;

SELECT
    mutation_id,
    command,
    create_time,
    parts_to_do,
    is_done,
    latest_fail_reason
FROM system.mutations
WHERE database = 'analytics'
  AND table = 'payment_mutation_demo'
ORDER BY create_time DESC;

SELECT PaymentId, Amount
FROM analytics.payment_mutation_demo
WHERE PaymentId = 1;

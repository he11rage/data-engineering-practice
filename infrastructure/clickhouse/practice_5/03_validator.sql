-- Контрольные запросы для Core-слоя и витрины ClickHouse.

SELECT throwIf(count() != 1000, 'lake.film: ожидалось 1000 строк')
FROM lake.film;

SELECT throwIf(count() != 4581, 'lake.inventory: ожидалось 4581 строку')
FROM lake.inventory;

SELECT throwIf(count() != 16044, 'lake.rental: ожидалось 16044 строки')
FROM lake.rental;

SELECT throwIf(count() != 16049, 'lake.payment: ожидалось 16049 строк')
FROM lake.payment;

SELECT throwIf(
    abs(toFloat64(sum(Amount)) - 67416.51) > 0.001,
    'lake.payment: сумма платежей должна быть 67416.51'
)
FROM lake.payment;

SELECT throwIf(
    count() != 16049,
    'analytics.rental_sales: потеряны платежи'
)
FROM analytics.rental_sales;

SELECT throwIf(
    countIf(RentalId IS NULL) != 5,
    'analytics.rental_sales: ожидалось 5 платежей без RentalId'
)
FROM analytics.rental_sales;

SELECT throwIf(
    abs(toFloat64(sum(Amount)) - 67416.51) > 0.001,
    'analytics.rental_sales: неверная сумма платежей'
)
FROM analytics.rental_sales;

SELECT
    ifNull(Rating, 'NO_RENTAL') AS rating,
    count() AS payments,
    sum(Amount) AS revenue
FROM analytics.rental_sales
GROUP BY rating
ORDER BY rating;

SELECT
    database,
    name,
    engine,
    partition_key,
    sorting_key
FROM system.tables
WHERE database = 'lake'
   OR (database = 'analytics' AND name IN (
       'rental_sales',
       'payment_versions_demo',
       'payment_mutation_demo'
   ))
ORDER BY database, name;

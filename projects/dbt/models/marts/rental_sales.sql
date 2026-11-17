{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    engine='MergeTree()',
    partition_by='toYYYYMM(PaymentDate)',
    order_by='(PaymentDate, PaymentId)'
) }}

{# 
  - materialized='incremental' и стратегия 'insert_overwrite' - incremental, чтобы не перезаписывать всю таблицу при добавлении новых данных и insert_overwrite перезаписываем партицию, если есть новые данные
  - engine='MergeTree()' - движок для ClickHouse, поддерживающий партиционирование (плюс нам не надо хранить историю версий, поэтому не используем ReplacingMergeTree)
  - partition_by='toYYYYMM(PaymentDate)' - 5 партиций по месяцам
  - order_by='(PaymentDate, PaymentId)' - сортируем по дате платежа и PaymentId
#}

WITH payments AS (
    SELECT *
    FROM {{ ref('stg_payment') }}

    {% if is_incremental() %}
    WHERE {{ recalculation_window('PaymentDate') }}
    {% endif %}
),
rental AS (
  SELECT * FROM {{ source('lake', 'rental') }}
),
inventory AS (
  SELECT * FROM {{ source('lake', 'inventory') }}
),
film AS (
  SELECT * FROM {{ source('lake', 'film') }}
)

SELECT
  p.PaymentId AS PaymentId,
  p.PaymentDate AS PaymentDate,
  p.Amount AS Amount,
  p.RentalId AS RentalId,
  p.CustomerId AS CustomerId,
  p.StaffId AS StaffId,
  r.InventoryId AS InventoryId,
  i.StoreId AS StoreId,
  f.FilmId AS FilmId,
  f.Title AS Title,
  f.Rating AS Rating,
  p.Ver AS Ver
FROM payments AS p
LEFT JOIN rental AS r ON p.RentalId = r.RentalId
LEFT JOIN inventory AS i ON r.InventoryId = i.InventoryId
LEFT JOIN film AS f ON i.FilmId = f.FilmId
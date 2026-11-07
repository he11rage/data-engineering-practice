{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='number'
) }}

select
    toUInt64(number) as number,
    concat('row_', toString(number)) as label,
    now() as loaded_at
from numbers(5)

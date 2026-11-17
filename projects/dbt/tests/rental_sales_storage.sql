{% set relation = ref('rental_sales') %}

with table_config as (
    select
        count() as tables_found,
        any(engine) as engine,
        any(partition_key) as partition_key,
        any(sorting_key) as sorting_key
    from system.tables
    where database = '{{ relation.schema }}'
      and name = '{{ relation.identifier }}'
),
active_parts as (
    select countDistinct(partition) as partitions
    from system.parts
    where database = '{{ relation.schema }}'
      and table = '{{ relation.identifier }}'
      and active
)

select 'table_config' as failed_check
from table_config
where tables_found != 1
   or not endsWith(engine, 'MergeTree')
   or empty(partition_key)
   or empty(sorting_key)

union all

select 'partition_count' as failed_check
from active_parts
where partitions < 2

with actual as (
    select
        count() as payments,
        uniqExact(PaymentId) as unique_payments,
        sum(Amount) as revenue,
        countIf(RentalId is null) as payments_without_rental
    from {{ ref('rental_sales') }}
)

select *
from actual
where payments != 16049
   or unique_payments != 16049
   or revenue != toDecimal64('67416.51', 2)
   or payments_without_rental != 5

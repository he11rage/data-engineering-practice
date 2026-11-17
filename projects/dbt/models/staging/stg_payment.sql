{{ config(materialized='view') }}

select
    toInt32(assumeNotNull(PaymentId)) as PaymentId,
    toDate(assumeNotNull(PaymentDate)) as PaymentDate,
    toDecimal64(assumeNotNull(Amount), 2) as Amount,
    RentalId,
    toInt32(assumeNotNull(CustomerId)) as CustomerId,
    toInt32(assumeNotNull(StaffId)) as StaffId,
    toInt32(assumeNotNull(Ver)) as Ver
from {{ source('lake', 'payment') }}

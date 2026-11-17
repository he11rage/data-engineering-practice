select
    PaymentId,
    RentalId,
    InventoryId,
    StoreId,
    FilmId,
    Title,
    Rating
from {{ ref('rental_sales') }}
where (RentalId is not null and InventoryId is null)
   or (
        InventoryId is not null
        and (StoreId is null or FilmId is null or Title is null or Rating is null)
   )

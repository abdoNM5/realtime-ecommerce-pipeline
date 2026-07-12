with source as (
    select * from {{ source('ecommerce_raw', 'raw_orders') }}
),
renamed as (
    select
        order_id,
        user_id,
        product_id,
        order_timestamp,
        quantity,
        unit_price,
        total_amount,
        status,
        ingested_at as raw_ingested_at
    from source
    qualify row_number() over (partition by order_id order by ingested_at desc) = 1
)
select * from renamed

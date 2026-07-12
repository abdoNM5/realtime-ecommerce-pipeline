with source as (
    select * from {{ source('ecommerce_raw', 'raw_products') }}
),
renamed as (
    select
        product_id,
        title as product_name,
        price,
        category_id,
        description,
        created_at,
        updated_at,
        ingested_at as raw_ingested_at
    from source
    qualify row_number() over (partition by product_id order by ingested_at desc) = 1
)
select * from renamed

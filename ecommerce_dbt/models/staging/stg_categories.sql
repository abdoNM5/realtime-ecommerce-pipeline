with source as (
    select * from {{ source('ecommerce_raw', 'raw_categories') }}
),
renamed as (
    select
        category_id,
        name as category_name,
        ingested_at as raw_ingested_at
    from source
    qualify row_number() over (partition by category_id order by ingested_at desc) = 1
)
select * from renamed

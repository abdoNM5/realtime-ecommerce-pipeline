WITH source as (
    select * from {{source('ecommerce_raw','raw_users')}}
),
renamed as (
    select 
         user_id,
         email,
         name as user_name,
         role,
         avatar as avatar_url,
         created_at,
         updated_at,
         ingested_at as raw_ingested_at
         from source
         qualify row_number() over (partition by user_id order by ingested_at desc) = 1
)

select * from renamed
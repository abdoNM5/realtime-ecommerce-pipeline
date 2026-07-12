with stg_products as (
    select * from {{ ref('stg_products')}}
),
stg_categories as (
    select * from {{ref('stg_categories')}}
),
final as (
    select
        p.product_id,
        p.product_name,
        p.price,
        p.description,
        c.category_name,
        p.created_at,
        p.updated_at
    from stg_products p
    left join stg_categories c on p.category_id = c.category_id
)
select * from final
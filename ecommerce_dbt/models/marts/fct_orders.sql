with stg_orders as (
    select * from {{ ref('stg_orders') }}
),

final as (
    select
        order_id,
        user_id,
        product_id,
        order_timestamp,
        quantity,
        unit_price,
        total_amount,
        status
    from stg_orders
)

select * from final

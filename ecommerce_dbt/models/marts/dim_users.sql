with stg_users as (
    select * from {{ ref('stg_users')}}
),
final as (
    select 
        user_id,
        user_name,
        email,
        role,
        avatar_url,
        created_at,
        updated_at
    from stg_users
)
select * from final 

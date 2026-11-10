with mart as (
    select
        count(*)                       as orders_count,
        coalesce(sum(order_amount), 0) as revenue
    from {{ ref('fct_orders') }}
    where is_confirmed
),

source_orders as (
    select
        count(*)                       as orders_count,
        coalesce(sum(o.total_amount), 0) as revenue
    from {{ source('shop', 'orders') }} as o
    where o.status = 'paid'
      and exists (
          select 1
          from {{ source('shop', 'payments') }} as p
          where p.order_id = o.order_id
            and p.payment_status = 'success'
            and p.amount > 0
      )
)

select
    m.orders_count as mart_orders_count,
    s.orders_count as source_orders_count,
    m.revenue      as mart_revenue,
    s.revenue      as source_revenue
from mart as m
cross join source_orders as s
where m.orders_count <> s.orders_count
   or m.revenue <> s.revenue

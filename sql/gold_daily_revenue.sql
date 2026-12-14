-- Gold layer as a dbt-style incremental model.
-- Dialect: Snowflake / Microsoft Fabric warehouse (near-identical here).
-- The region column doubles as the row-level-security key consumed by the
-- Power BI semantic model, so governance is designed into the gold layer.

{{ config(
    materialized = 'incremental',
    unique_key = ['order_date', 'region'],
    incremental_strategy = 'merge'
) }}

with silver_orders as (

    select
        order_id,
        customer_id,
        region,
        order_date,
        quantity,
        unit_price,
        quantity * unit_price as line_total
    from {{ ref('silver_orders') }}

    {% if is_incremental() %}
    -- Only reprocess recent partitions; the merge makes re-runs idempotent.
    where order_date >= dateadd(day, -3, current_date)
    {% endif %}

)

select
    order_date,
    region,
    count(*)              as order_count,
    sum(quantity)         as units_sold,
    round(sum(line_total), 2) as revenue
from silver_orders
group by order_date, region

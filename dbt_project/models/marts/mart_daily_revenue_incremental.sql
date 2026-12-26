-- GOLD incremental mart: daily revenue by borough and payment method.
-- Demonstrates the production pattern the full-refresh marts do not:
-- incremental merge on a grain key, late-arriving lookback window, and a
-- Snowflake clustering key. DuckDB dev uses delete+insert (no merge support
-- in the same form), Snowflake prod uses merge. Same model, both adapters.
{{
  config(
    materialized='incremental',
    unique_key=['pickup_date', 'borough', 'payment_method'],
    incremental_strategy='merge' if target.type == 'snowflake' else 'delete+insert',
    cluster_by=['pickup_date'] if target.type == 'snowflake' else none,
    on_schema_change='sync_all_columns'
  )
}}

with trips as (
    select * from {{ ref('stg_yellow_trips') }}
    {% if is_incremental() %}
    -- Reprocess a 3-day lookback so late/corrected trips restate cleanly
    -- instead of double-counting or being missed.
    {% if target.type == 'snowflake' %}
    where cast(pickup_at as date) >= (
        select dateadd(day, -3, max(pickup_date)) from {{ this }}
    )
    {% else %}
    where cast(pickup_at as date) >= (
        select max(pickup_date) - interval 3 day from {{ this }}
    )
    {% endif %}
    {% endif %}
),
zones as (
    select * from {{ ref('taxi_zone_lookup') }}
)
select
    cast(t.pickup_at as date)                        as pickup_date,
    coalesce(z.Borough, 'Unknown')                   as borough,
    case t.payment_type
        when 1 then 'Credit card' when 2 then 'Cash'
        when 3 then 'No charge'   when 4 then 'Dispute'
        when 5 then 'Unknown'     when 6 then 'Voided trip'
        else 'Other' end                             as payment_method,
    count(*)                                         as trips,
    round(sum(t.total_amount), 2)                    as revenue,
    round(sum(t.tip_amount), 2)                      as tip_sum,
    current_timestamp                                as _built_at
from trips t
left join zones z on t.pickup_location_id = z.LocationID
group by 1, 2, 3

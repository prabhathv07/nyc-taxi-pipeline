-- Snapshot the TLC zone dimension so borough/zone renames are historized
-- (SCD2) instead of silently rewriting history in revenue-by-zone.
-- Check strategy because the seed has no updated_at column.
{% snapshot snap_taxi_zones %}

{{
  config(
    target_schema='snapshots',
    unique_key='LocationID',
    strategy='check',
    check_cols=['Borough', 'Zone', 'service_zone']
  )
}}

select * from {{ ref('taxi_zone_lookup') }}

{% endsnapshot %}

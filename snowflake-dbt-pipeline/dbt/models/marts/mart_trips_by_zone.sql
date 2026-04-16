-- models/marts/mart_trips_by_zone.sql
-- Aggregated trip metrics by pickup zone — supports geographic analysis

{{
    config(
        materialized='incremental',
        unique_key=['trip_month', 'pickup_location_id'],
        incremental_strategy='merge',
        cluster_by=['trip_month']
    )
}}

with enriched as (
    select * from {{ ref('int_trips_enriched') }}

    {% if is_incremental() %}
        where trip_month >= (select max(trip_month) from {{ this }})
    {% endif %}
),

zone_summary as (
    select
        trip_month,
        pickup_location_id,

        -- Volume
        count(*)                                    as total_trips,
        sum(passenger_count)                        as total_passengers,

        -- Revenue
        round(sum(total_amount), 2)                 as total_revenue,
        round(avg(total_amount), 2)                 as avg_fare,
        round(avg(tip_percentage), 2)               as avg_tip_pct,

        -- Distance & Duration
        round(avg(trip_distance_miles), 2)          as avg_distance_miles,
        round(avg(trip_duration_minutes), 2)        as avg_duration_minutes,

        -- Most common destinations (top dropoff zone)
        mode(dropoff_location_id)                   as most_common_dropoff_zone,

        -- Peak hour
        mode(hour_of_day)                           as peak_pickup_hour,

        current_timestamp()                         as updated_at

    from enriched
    group by 1, 2
)

select * from zone_summary

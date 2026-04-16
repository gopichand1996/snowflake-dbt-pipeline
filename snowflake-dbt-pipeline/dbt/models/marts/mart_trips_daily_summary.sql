-- models/marts/mart_trips_daily_summary.sql
-- Daily aggregated summary of NYC Taxi trips — primary analytical mart

{{
    config(
        materialized='incremental',
        unique_key='trip_date',
        incremental_strategy='merge',
        cluster_by=['trip_date']
    )
}}

with enriched as (
    select * from {{ ref('int_trips_enriched') }}

    {% if is_incremental() %}
        where trip_date >= (select max(trip_date) from {{ this }})
    {% endif %}
),

daily_summary as (
    select
        trip_date,
        day_type,

        -- Volume
        count(*)                                        as total_trips,
        sum(passenger_count)                            as total_passengers,

        -- Distance
        round(sum(trip_distance_miles), 2)              as total_miles,
        round(avg(trip_distance_miles), 2)              as avg_trip_distance_miles,

        -- Duration
        round(avg(trip_duration_minutes), 2)            as avg_trip_duration_minutes,

        -- Revenue
        round(sum(total_amount), 2)                     as total_revenue,
        round(avg(total_amount), 2)                     as avg_fare_per_trip,
        round(sum(tip_amount), 2)                       as total_tips,
        round(avg(tip_percentage), 2)                   as avg_tip_percentage,

        -- Speed
        round(avg(avg_speed_mph), 2)                    as avg_speed_mph,

        -- Payment breakdown
        count(case when payment_type = 'credit_card' then 1 end)    as credit_card_trips,
        count(case when payment_type = 'cash' then 1 end)           as cash_trips,

        -- Time of day breakdown
        count(case when time_of_day = 'morning_rush' then 1 end)    as morning_rush_trips,
        count(case when time_of_day = 'evening_rush' then 1 end)    as evening_rush_trips,
        count(case when time_of_day = 'overnight'    then 1 end)    as overnight_trips,

        -- Distance buckets
        count(case when distance_bucket = 'short'     then 1 end)   as short_trips,
        count(case when distance_bucket = 'medium'    then 1 end)   as medium_trips,
        count(case when distance_bucket = 'long'      then 1 end)   as long_trips,
        count(case when distance_bucket = 'very_long' then 1 end)   as very_long_trips,

        current_timestamp()                             as updated_at

    from enriched
    group by 1, 2
)

select * from daily_summary

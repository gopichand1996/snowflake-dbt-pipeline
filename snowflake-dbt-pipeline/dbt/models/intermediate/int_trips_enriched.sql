-- models/intermediate/int_trips_enriched.sql
-- Enriches staging trips with derived business metrics and categorizations

with trips as (
    select * from {{ ref('stg_nyc_taxi__trips') }}
),

enriched as (
    select
        -- Keys
        trip_id,

        -- Time dimensions
        pickup_at,
        dropoff_at,
        trip_duration_minutes,
        date_trunc('day', pickup_at)                    as trip_date,
        date_trunc('month', pickup_at)                  as trip_month,
        dayofweek(pickup_at)                            as day_of_week,
        hour(pickup_at)                                 as hour_of_day,

        -- Time of day bucket
        case
            when hour(pickup_at) between 6  and 9  then 'morning_rush'
            when hour(pickup_at) between 10 and 15 then 'midday'
            when hour(pickup_at) between 16 and 19 then 'evening_rush'
            when hour(pickup_at) between 20 and 23 then 'evening'
            else 'overnight'
        end                                             as time_of_day,

        -- Weekday/weekend
        case
            when dayofweek(pickup_at) in (1, 7) then 'weekend'
            else 'weekday'
        end                                             as day_type,

        -- Location
        pickup_location_id,
        dropoff_location_id,

        -- Trip details
        passenger_count,
        trip_distance_miles,

        -- Speed (mph)
        case
            when trip_duration_minutes > 0
            then round(trip_distance_miles / (trip_duration_minutes / 60.0), 2)
            else null
        end                                             as avg_speed_mph,

        -- Fares
        fare_amount,
        tip_amount,
        tolls_amount,
        total_amount,

        -- Tip percentage
        case
            when fare_amount > 0
            then round((tip_amount / fare_amount) * 100, 2)
            else 0
        end                                             as tip_percentage,

        -- Payment type label
        case payment_type_id
            when 1 then 'credit_card'
            when 2 then 'cash'
            when 3 then 'no_charge'
            when 4 then 'dispute'
            when 5 then 'unknown'
            when 6 then 'voided_trip'
        end                                             as payment_type,

        -- Rate code label
        case rate_code_id
            when 1 then 'standard'
            when 2 then 'jfk'
            when 3 then 'newark'
            when 4 then 'nassau_westchester'
            when 5 then 'negotiated'
            when 6 then 'group_ride'
        end                                             as rate_code,

        -- Trip distance bucket
        case
            when trip_distance_miles < 1  then 'short'
            when trip_distance_miles < 5  then 'medium'
            when trip_distance_miles < 15 then 'long'
            else 'very_long'
        end                                             as distance_bucket,

        -- Metadata
        _ingested_at

    from trips
)

select * from enriched

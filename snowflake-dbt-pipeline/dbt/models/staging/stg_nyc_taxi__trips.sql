-- models/staging/stg_nyc_taxi__trips.sql
-- Cleans and standardizes raw NYC Yellow Taxi trip records

with source as (
    select * from {{ source('raw', 'raw_nyc_taxi_trips') }}
),

cleaned as (
    select
        -- Identifiers
        {{ dbt_utils.generate_surrogate_key([
            'tpep_pickup_datetime',
            'tpep_dropoff_datetime',
            'pulocationid',
            'dolocationid',
            'fare_amount'
        ]) }}                                       as trip_id,

        -- Timestamps
        cast(tpep_pickup_datetime as timestamp)     as pickup_at,
        cast(tpep_dropoff_datetime as timestamp)    as dropoff_at,

        -- Derived time fields
        datediff(
            'minute',
            tpep_pickup_datetime,
            tpep_dropoff_datetime
        )                                           as trip_duration_minutes,

        -- Location
        cast(pulocationid as integer)               as pickup_location_id,
        cast(dolocationid as integer)               as dropoff_location_id,

        -- Trip details
        cast(passenger_count as integer)            as passenger_count,
        cast(trip_distance as float)                as trip_distance_miles,
        cast(ratecodeid as integer)                 as rate_code_id,

        -- Fares
        cast(fare_amount as float)                  as fare_amount,
        cast(extra as float)                        as extra_charges,
        cast(mta_tax as float)                      as mta_tax,
        cast(tip_amount as float)                   as tip_amount,
        cast(tolls_amount as float)                 as tolls_amount,
        cast(improvement_surcharge as float)        as improvement_surcharge,
        cast(total_amount as float)                 as total_amount,

        -- Payment
        cast(payment_type as integer)               as payment_type_id,

        -- Metadata
        _ingested_at,
        _source

    from source
    where
        tpep_pickup_datetime is not null
        and tpep_dropoff_datetime is not null
        and trip_distance > 0
        and fare_amount > 0
        and passenger_count between 1 and 8
        and tpep_dropoff_datetime > tpep_pickup_datetime
)

select * from cleaned

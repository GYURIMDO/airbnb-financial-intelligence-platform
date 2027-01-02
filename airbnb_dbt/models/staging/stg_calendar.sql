-- CREATING STAGING MODEL
WITH source AS (

    SELECT *
    FROM {{ source('silver', 'calendar') }}

),

renamed AS (

    SELECT
        -- Primary identifiers
        listing_id,
        city,
        snapshot_date,

        -- Calendar attributes
        date AS calendar_date,
        available AS is_available,

        -- Booking restrictions
        minimum_nights,
        maximum_nights,
        is_valid_night_range

    FROM source

)

SELECT *
FROM renamed
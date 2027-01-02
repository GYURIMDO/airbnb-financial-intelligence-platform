WITH source AS (

    SELECT *
    FROM {{ source('silver', 'reviews') }}

),

renamed AS (

    SELECT
        -- Primary identifiers
        listing_id,
        city,
        snapshot_date,

        -- Review attributes
        review_id,
        reviewer_id,
        review_date,
        comments

    FROM source

)
SELECT *
FROM renamed
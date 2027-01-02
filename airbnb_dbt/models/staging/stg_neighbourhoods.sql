WITH source AS (
    SELECT * 
    FROM {{ source('silver', 'neighbourhoods') }}
),
renamed AS (
    SELECT
        NEIGHBOURHOOD,
        CITY,
        SNAPSHOT_DATE
    FROM source
)
SELECT *
FROM renamed
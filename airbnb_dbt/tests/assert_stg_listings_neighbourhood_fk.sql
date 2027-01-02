SELECT
    l.listing_id,
    l.neighbourhood,
    l.city,
    l.snapshot_date
FROM {{ ref('stg_listings') }} AS l
LEFT JOIN {{ ref('stg_neighbourhoods') }} AS n
    ON l.neighbourhood = n.neighbourhood
    AND l.city = n.city
    AND l.snapshot_date = n.snapshot_date
WHERE n.neighbourhood IS NULL
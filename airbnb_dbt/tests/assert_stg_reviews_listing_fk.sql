SELECT
    r.listing_id,
    r.review_id,
    r.city,
    r.snapshot_date
FROM {{ ref('stg_reviews') }} AS r
LEFT JOIN {{ ref('stg_listings') }} AS l
    ON r.listing_id = l.listing_id
    AND r.city = l.city
    AND r.snapshot_date = l.snapshot_date
WHERE l.listing_id IS NULL
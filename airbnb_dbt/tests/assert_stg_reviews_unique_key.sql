SELECT
    listing_id,
    review_id,
    city,
    snapshot_date,
    COUNT(*) AS duplicate_count
FROM {{ ref('stg_reviews') }}
GROUP BY
    listing_id,
    review_id,
    city,
    snapshot_date
HAVING COUNT(*) > 1
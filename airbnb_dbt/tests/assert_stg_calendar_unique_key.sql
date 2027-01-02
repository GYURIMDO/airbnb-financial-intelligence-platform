SELECT 
    listing_id,
    city,
    snapshot_date,
    calendar_date,
    COUNT(*) AS duplicate_count
FROM {{ ref('stg_calendar') }}
GROUP BY listing_id, city, snapshot_date, calendar_date
HAVING COUNT(*) > 1
SELECT 
    c.listing_id,
    c.city,
    c.snapshot_date,
    c.calendar_date,
FROM {{ ref('stg_calendar') }} c
LEFT JOIN {{ ref('stg_listings') }} l
    ON c.listing_id = l.listing_id
    AND c.city = l.city
    AND c.snapshot_date = l.snapshot_date
WHERE l.listing_id IS NULL
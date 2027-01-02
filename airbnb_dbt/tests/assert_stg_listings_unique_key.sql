SELECT
    listing_id,
    city,
    snapshot_date,
    count(*) AS duplicate_count
from {{ ref('stg_listings') }}
group by listing_id, city, snapshot_date
having count(*) > 1

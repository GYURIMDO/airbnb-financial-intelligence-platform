SELECT
    neighbourhood,
    city,
    snapshot_date,
    COUNT(*) AS duplicate_count
FROM {{ ref('stg_neighbourhoods') }}
GROUP BY
    neighbourhood,
    city,
    snapshot_date
HAVING COUNT(*) > 1
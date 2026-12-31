SELECT name, room_type, price
FROM listings
WHERE price > 200;

SELECT
    room_type,
    COUNT(*) AS total_listings,
    ROUND(AVG(price), 2) AS avg_price
FROM listings
GROUP BY room_type
ORDER BY avg_price DESC;



SELECT
    listings.id,
    listings.name,
    listings.price,
    COUNT(reviews.id) AS review_count
FROM listings
LEFT JOIN reviews
    ON listings.id = reviews.listing_id
GROUP BY listings.id, listings.name, listings.price
ORDER BY review_count DESC
LIMIT 10;


SELECT price, price_quote_price_per_night
FROM listings
WHERE price <> price_quote_price_per_night::numeric;


WITH source AS (

    SELECT *
    FROM {{ source('silver', 'listings') }}

),

renamed AS (

    SELECT
        -- Primary identifiers
        listing_id,
        host_id,
        scrape_id,
        city,
        snapshot_date,
        last_scraped,

        -- Property attributes
        property_type,
        room_type,
        accommodates,
        bedrooms,
        beds,
        bathrooms,
        bathrooms_text,
        bathroom_type,
        amenities,

        -- Location
        neighbourhood_cleansed AS neighbourhood,
        latitude,
        longitude,

        -- Host attributes
        host_is_superhost,
        host_identity_verified,
        host_has_profile_pic,
        hosts_time_as_host_months,
        hosts_time_as_user_months,
        host_listings_count,

        -- Pricing and revenue
        price AS nightly_price,
        price_quote_total_price,
        price_quote_checkin_date,
        price_quote_checkout_date,
        estimated_revenue_l365d,

        -- Availability and occupancy
        has_availability,
        availability_30,
        availability_60,
        availability_90,
        availability_365,
        availability_eoy,
        estimated_occupancy_l365d,

        -- Booking restrictions
        minimum_nights,
        maximum_nights,
        minimum_nights_avg_ntm,
        maximum_nights_avg_ntm,

        -- Review activity
        number_of_reviews,
        number_of_reviews_ltm,
        number_of_reviews_l30d,
        number_of_reviews_ly,
        reviews_per_month,
        first_review,
        last_review,

        -- Review scores
        review_scores_rating,
        review_scores_accuracy,
        review_scores_cleanliness,
        review_scores_checkin,
        review_scores_communication,
        review_scores_location,
        review_scores_value,

        -- Host portfolio
        calculated_host_listings_count,
        calculated_host_listings_count_entire_homes,
        calculated_host_listings_count_private_rooms,
        calculated_host_listings_count_shared_rooms

    FROM source

)

SELECT *
FROM renamed
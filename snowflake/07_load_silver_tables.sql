
-- LOAD LISTING DATA
COPY INTO AIRBNB_DB.SILVER.LISTINGS
FROM @AIRBNB_DB.SILVER.AIRBNB_SILVER_STAGE/listings/city=toronto/snapshot_date=2026-09-16/
FILE_FORMAT = (
    FORMAT_NAME = 'AIRBNB_DB.SILVER.PARQUET_FORMAT'
)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
PATTERN = '.*[.]parquet'
ON_ERROR = ABORT_STATEMENT;


SELECT count(*) as total_rows
FROM AIRBNB_DB.SILVER.LISTINGS;



-- LOAD CALENDAR
COPY INTO AIRBNB_DB.SILVER.CALENDAR (
    LISTING_ID,
    DATE,
    AVAILABLE,
    MINIMUM_NIGHTS,
    MAXIMUM_NIGHTS,
    IS_VALID_NIGHT_RANGE,
    CITY,
    SNAPSHOT_DATE
)
FROM (
    SELECT
        $1:listing_id::NUMBER(38,0),
        $1:date::DATE,
        $1:available::BOOLEAN,
        $1:minimum_nights::NUMBER(38,0),
        $1:maximum_nights::NUMBER(38,0),
        $1:is_valid_night_range::BOOLEAN,

        SPLIT_PART(
            SPLIT_PART(
                METADATA$FILENAME, 'city=', 2
            ),
            '/',
            1
        ),

        TO_DATE(
            SPLIT_PART(
                SPLIT_PART(
                    METADATA$FILENAME, 'snapshot_date=', 2
                ),'/',1
            )
        )
    FROM @AIRBNB_DB.SILVER.AIRBNB_SILVER_STAGE/calendar/city=toronto/snapshot_date=2026-09-16/
)
FILE_FORMAT = (
    FORMAT_NAME = 'AIRBNB_DB.SILVER.PARQUET_FORMAT'
)
PATTERN = '.*[.]parquet'
ON_ERROR = ABORT_STATEMENT;




-- LOAD THE DATA
COPY INTO AIRBNB_DB.SILVER.REVIEWS (
     LISTING_ID,
    REVIEW_ID,
    REVIEW_DATE,
    REVIEWER_ID,
    COMMENTS,
    CITY,
    SNAPSHOT_DATE
)
FROM (
    SELECT 
        $1:listing_id::NUMBER(38,0),
        $1:review_id::NUMBER(38,0),
        $1:review_date::DATE,
        $1:reviewer_id::NUMBER(38,0),
        $1:comments::VARCHAR,

        SPLIT_PART(
            SPLIT_PART(METADATA$FILENAME, 'city=', 2),
            '/', 1
        ),

        TO_DATE(
            SPLIT_PART(
                SPLIT_PART(METADATA$FILENAME, 'snapshot_date=', 2),
                '/', 1
            )
        )
    FROM @AIRBNB_DB.SILVER.AIRBNB_SILVER_STAGE/reviews/city=toronto/snapshot_date=2026-09-16/
)
FILE_FORMAT = (
    FORMAT_NAME = 'AIRBNB_DB.SILVER.PARQUET_FORMAT'
)
PATTERN = '.*[.]parquet'
ON_ERROR = ABORT_STATEMENT;




COPY INTO AIRBNB_DB.SILVER.NEIGHBOURHOODS (
    NEIGHBOURHOOD,
    CITY,
    SNAPSHOT_DATE
)
FROM (
    SELECT
        $1:neighbourhood::VARCHAR,

        SPLIT_PART(
            SPLIT_PART(METADATA$FILENAME, 'city=', 2),
            '/', 1
        ),

        TO_DATE(
            SPLIT_PART(
                SPLIT_PART(METADATA$FILENAME, 'snapshot_date=', 2),
                '/', 1
            )
        )

    FROM @AIRBNB_DB.SILVER.AIRBNB_SILVER_STAGE/neighbourhoods/city=toronto/snapshot_date=2026-09-16/
)
FILE_FORMAT = (
    FORMAT_NAME = 'AIRBNB_DB.SILVER.PARQUET_FORMAT'
)
PATTERN = '.*[.]parquet'
ON_ERROR = ABORT_STATEMENT;

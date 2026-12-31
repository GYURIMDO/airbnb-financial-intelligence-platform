from pyspark.sql import SparkSession, functions as F

BOOLEAN_COLUMNS = [
    "host_is_superhost",
    "host_has_profile_pic",
    "host_identity_verified",
    "has_availability",
]

FINANCIAL_COLUMNS = {
    "price_quote_total_price": "decimal(14,2)",
    "estimated_revenue_l365d": "decimal(14,2)"
}


# 59 columns
SILVER_LISTINGS_COLUMNS = [
    # Identifiers and metadata
    "listing_id",
    "host_id",
    "scrape_id",
    "city",
    "snapshot_date",
    "last_scraped",

    # Property information
    "property_type",
    "room_type",
    "accommodates",
    "bedrooms",
    "beds",
    "bathrooms",
    "bathrooms_text",
    "bathroom_type",
    "amenities",

    # Location
    "neighbourhood_cleansed",
    "latitude",
    "longitude",

    # Host information
    "host_is_superhost",
    "host_identity_verified",
    "host_has_profile_pic",
    "hosts_time_as_host_months",
    "hosts_time_as_user_months",
    "host_listings_count",

    # Financial information
    "price",
    "price_quote_total_price",
    "price_quote_checkin_date",
    "price_quote_checkout_date",
    "estimated_revenue_l365d",

    # Availability and booking restrictions
    "has_availability",
    "availability_30",
    "availability_60",
    "availability_90",
    "availability_365",
    "availability_eoy",
    "estimated_occupancy_l365d",
    "minimum_nights",
    "maximum_nights",
    "minimum_nights_avg_ntm",
    "maximum_nights_avg_ntm",

    # Review information
    "number_of_reviews",
    "number_of_reviews_ltm",
    "number_of_reviews_l30d",
    "number_of_reviews_ly",
    "reviews_per_month",
    "first_review",
    "last_review",
    "review_scores_rating",
    "review_scores_accuracy",
    "review_scores_cleanliness",
    "review_scores_checkin",
    "review_scores_communication",
    "review_scores_location",
    "review_scores_value",

    # Host portfolio
    "calculated_host_listings_count",
    "calculated_host_listings_count_entire_homes",
    "calculated_host_listings_count_private_rooms",
    "calculated_host_listings_count_shared_rooms"
]


def create_spark_session():
    """
    Create a SparkSession with the necessary configurations.
    """
    return ( 
        SparkSession.builder \
        .appName("AirbnbBronzeToSilver") \
        .master("local[2]")
        .getOrCreate()
    )

def read_raw_data(spark, file_path):
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option('multiline', 'true')
        .option('escape', '"')
        .csv(file_path)
    )

def check_missing_values(df):
    df.select([
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(c)
        for c in df.columns
    ]).show(truncate=False, vertical=True)

def validate_primary_key(df, keys):
    total_rows = df.count()
    distinct_keys = df.select(*keys).distinct().count()

    # count at least one pk is null
    null_keys = df.filter(
        F.expr(" OR ".join(f"`{key}` IS NULL" for key in keys))
    ).count()

    if total_rows != distinct_keys or null_keys > 0:
        raise ValueError(f"Invalid primary key: {keys}")

    print(f"Primary key validated: {keys}")

def validate_foreign_key(child, parent, fk, pk):
    orphan_rows = child.join(
        parent.select(pk),
        child[fk] == parent[pk],
        "left_anti"
    )

    orphan_count = orphan_rows.count()

    if orphan_count > 0:
        raise ValueError(
            f"Foreign key validation failed: {fk} in child does not match {pk} in parent. "
            f"Orphan rows count: {orphan_count}"
        )

    print(f"Foreign key validated: {fk} in child matches {pk} in parent.")

def clean_listings(df):
    df = (
        df
        .withColumnRenamed("id", "listing_id")
        .withColumn(
            "scrape_id",
            F.col("scrape_id").cast("string")
        )
        .withColumn(
            "price",
            F.regexp_replace(
                F.col("price"), r"[$,]", ""
            ).cast("decimal(12,2)")
        )
        .withColumn(
            "bathrooms",
            extract_bathrooms("bathrooms_text")
        )
        .withColumn(
            "bathroom_type",
            extract_bathroom_type("bathrooms_text")
        )
        .withColumn("city", F.lit("toronto"))
        .withColumn(
            "snapshot_date",
            F.to_date(
                F.substring(F.col("scrape_id"), 1, 8),
                "yyyyMMdd"
            )
        )
    )
    
    for column in BOOLEAN_COLUMNS:
        df = df.withColumn(
            column,
            to_boolean(column)
        )

    for column, data_type in FINANCIAL_COLUMNS.items():
        df = df.withColumn(
            column,
            F.col(column).cast(data_type)
        )

    return df.select(*SILVER_LISTINGS_COLUMNS)

def to_boolean(column_name):
    return (
        F.when(F.col(column_name) == "t", True)
        .when(F.col(column_name) == "f", False)
        .otherwise(None)
    )

def extract_bathrooms(column_name):
    col = F.lower(F.col(column_name))

    return (
        F.when(col.contains("half-bath"), 0.5)
        .otherwise(
            F.regexp_extract(
                col, r"(\d+(?:\.\d+)?)", 1
            ).cast("double")
        )
    )

def extract_bathroom_type(column_name):
    col = F.lower(F.col(column_name))

    return (
        F.when(col.isNull(), None)
        .when(col.contains("shared"), "shared")
        .when(col.contains("private"), "private")
        .otherwise("unspecified")
    )

def transform_calendar(calendar):

    silver_calendar = (
        calendar
        .withColumn(
            "available",
            F.when(F.col("available") == 't', True)
            .when(F.col("available") == 'f', False)
            .otherwise(None)
        )
        .withColumn(
            "is_valid_night_range",
            (F.col("minimum_nights") > 0 ) &
            (F.col("maximum_nights") > 0 ) &
            (F.col("minimum_nights") <= F.col("maximum_nights"))
        )
    )

    return silver_calendar

def transform_reviews(reviews):
    silver_reviews = (
        reviews
        .withColumnRenamed("id",'review_id')
        .withColumnRenamed('date', 'review_date')
        .withColumn('comments', F.trim(F.col('comments')))
        .drop('reviewer_name')
    )

    return silver_reviews


def transform_neighbourhoods(neighbourhoods):
    silver_neighbourhoods = (
        neighbourhoods
        .drop("neighbourhood_group")
        .withColumn(
            'neighbourhood',
            F.trim(F.col('neighbourhood'))
        )
    )

    return silver_neighbourhoods


def export_parquet(df, output_path):
    df.write \
        .mode('overwrite') \
        .parquet(output_path)

    print(f"Successfully exported: {output_path}")


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    city = 'toronto'
    snapshot_date = '2026-09-16'

    raw_path = f"data/raw/city={city}/snapshot_date={snapshot_date}"

    try:
        # 1. Read Bronze data
        listings = read_raw_data(spark, f"{raw_path}/listings.csv.gz")
        calendar = read_raw_data(spark, f"{raw_path}/calendar.csv.gz")
        reviews = read_raw_data(spark, f"{raw_path}/reviews.csv.gz")
        neighbourhoods = read_raw_data(spark, f"{raw_path}/neighbourhoods.csv")

        # 2. Transform Bronze to Silver
        silver_listings = clean_listings(listings)
        silver_calendar = transform_calendar(calendar)
        silver_reviews = transform_reviews(reviews)
        silver_neighbourhoods = transform_neighbourhoods(neighbourhoods)

        # 3. Validate primary keys
        validate_primary_key(silver_listings, ["listing_id"])
        validate_primary_key(silver_calendar, ["listing_id", "date"])
        validate_primary_key(silver_reviews, ["review_id", "listing_id"])
        validate_primary_key(silver_neighbourhoods, ["neighbourhood"])

        # 4. Validate foreign keys
        validate_foreign_key(
            silver_calendar, silver_listings,
            "listing_id", "listing_id"
        )
        validate_foreign_key(
            silver_reviews, silver_listings,
            "listing_id", "listing_id"
        )

        validate_foreign_key(
            silver_listings, silver_neighbourhoods,
            "neighbourhood_cleansed", "neighbourhood"
        )
        
        # 5. Export Silver datasets
        datasets = {
            "listings" : silver_listings,
            "calendar" : silver_calendar,
            "reviews": silver_reviews,
            "neighbourhoods" : silver_neighbourhoods
        }

        print(silver_listings.columns)

        for name, df in datasets.items():
            output_path = (
                f"data/processed/{name}/city={city}/snapshot_date={snapshot_date}"
            )

            export_parquet(df, output_path)

        print("Bronze-to-Silver pipeline completed successfully.")

    finally:
        spark.stop()
        
if __name__ == "__main__":
    main()


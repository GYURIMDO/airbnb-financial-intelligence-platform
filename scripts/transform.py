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
                  
def main():
    spark = create_spark_session()

    listings = read_raw_data(spark, "data/raw/listings.csv.gz")
    calendar = read_raw_data(spark, "data/raw/calendar.csv.gz")
    reviews = read_raw_data(spark, "data/raw/reviews.csv.gz")
    neighbourhoods = read_raw_data(spark, "data/raw/neighbourhoods.csv")

    # listings.printSchema()
    # print("Number of rows:", listings.count())
    # check_missing_values(listings)
    
    # listings.select(
    #     "price",
    #     "neighbourhood_cleansed",
    #     "host_since",
    #     "host_response_rate",
    #     "host_acceptance_rate",
    #     "host_total_listings_count",
    #     "host_is_superhost",
    #     "has_availability",
    #     "instant_bookable"
    # ).show(20, truncate=False)
    
    # listings.groupBy(
    #     F.col("price").isNull().alias("price_missing"),
    #     F.col("estimated_revenue_l365d").isNull().alias("revenue_missing")
    # ).count().show()


    # validate_primary_key(listings, ["id"])
    # validate_primary_key(calendar, ["listing_id", "date"])
    # validate_primary_key(reviews, ["id", 'listing_id'])
    # validate_primary_key(neighbourhoods, ["neighbourhood"])

    # determine why reviews key failed
    # print("Total reviews:", reviews.count())

    # print("Distinct review IDs:", reviews.select("id").distinct().count())

    # print("Null review IDs:", reviews.filter(F.col("id").isNull()).count())

    # reviews.filter(F.col("id") == 1758700524654752841).show(truncate=False, vertical=True)





    # validate foreign keys
    # validate_foreign_key(reviews, listings, "listing_id", "id")
    # validate_foreign_key(calendar, listings, "listing_id", "id")
    # validate_foreign_key(listings, neighbourhoods, "neighbourhood_cleansed", "neighbourhood")

    cleaned_listings = clean_listings(listings)
    # cleaned_listings.select(
    #     "listing_id",
    #     "scrape_id",
    #     "price",
    # ).show(20, truncate=False)

    # cleaned_listings.select(
    #     "listing_id",
    #     "scrape_id",
    #     "price"
    # ).printSchema()


    # cleaned_listings.select(
    #     "host_is_superhost",
    #     "host_has_profile_pic",
    #     "host_identity_verified",
    #     "has_availability"
    # ).show(20)

    

    # cleaned_listings.select(
    #     *BOOLEAN_COLUMNS
    # ).printSchema()




    # BATHROOMS
    # listings.groupBy("bathrooms_text") \
    #     .count() \
    #     .orderBy(F.desc("count")) \
    #     .show(50, truncate=False)

    # cleaned_listings.select(
    #     "bathrooms_text",
    #     "bathrooms",
    #     "bathroom_type"
    # ).distinct().show(50, truncate=False)
    
    # print(
    #     cleaned_listings.filter(
    #         F.col("bathrooms").isNull()
    #     ).count()
    # )

    # Standadize financial columns
    # cleaned_listings.select(
    #     "listing_id",
    #     "price",
    #     *FINANCIAL_COLUMNS.keys(),
    #     "city",
    #     "snapshot_date"
    # ).show(20, truncate=False)

    # Check if the columns are exactly the same
    # cleaned_listings.filter(
    #     ~F.col("price").eqNullSafe(
    #         F.col("price_quote_price_per_night")
    #     )
    # ).select(
    #     "listing_id",
    #     "price",
    #     "price_quote_price_per_night"
    # ).show(20)

    # cleaned_listings = clean_listings(listings)

    # print("Silver listings rows:", cleaned_listings.count())
    # print("Silver listings columns:", len(cleaned_listings.columns))

    # validate_primary_key(cleaned_listings, ["listing_id"])

    # cleaned_listings.printSchema()

    # CALENDAR DATA CLEANING
    

    spark.stop()
    
if __name__ == "__main__":
    main()


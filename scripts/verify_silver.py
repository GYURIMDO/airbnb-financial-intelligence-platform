from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName('VerifySilver')
    .master('local[2]')
    .getOrCreate()
)

spark.sparkContext.setLogLevel("Error")

expected_rows = {
    "listings": 22050,
    "calendar": 8048251,
    "reviews": 729202,
    "neighbourhoods": 140
}

for name, expected in expected_rows.items():
    path = (
        f"data/processed/{name}/city=toronto/snapshot_date=2026-09-16"
    )

    df = spark.read.parquet(path)
    actual = df.count()

    if actual != expected:
        raise ValueError(
            f"{name}: Expected {expected}, got {actual}"
        )

    print(f"{name}: {actual:,} rows - PASS")

    print(f"\n===== {name.upper()} SCHEMA =====")
    df.printSchema()    

spark.stop()
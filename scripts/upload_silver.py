import boto3
from pathlib import Path

BUCKET_NAME = "gyurimdo-airbnb-data-lake-723380318197-ca-central-1-an"
LOCAL_DIR = Path('data/processed')
S3_PREFIX = 'silver'

s3 = boto3.client('s3')
def delete_existing_snapshot(prefix):
    # Retrieves results across multiple API response pages
    paginator = s3.get_paginator("list_objects_v2") # lists exisitng s3 objects

    for page in paginator.paginate(
        Bucket=BUCKET_NAME,
        Prefix=prefix
    ):
        for obj in page.get("Contents", []): # Returns an empty list if no objects exist
            s3.delete_object(
                Bucket=BUCKET_NAME,
                Key=obj["Key"]
            )

            print(f"Deleted: {obj['Key']}")

def upload_silver(city, snapshot_date):

    datasets =[
        "listings",
        'calendar',
        'reviews',
        'neighbourhoods'
    ]

    for dataset in datasets:
        relative_dir = (
            f"{dataset}/city={city}/snapshot_date={snapshot_date}"
        )

        local_path = LOCAL_DIR / relative_dir
        s3_prefix = f"{S3_PREFIX}/{relative_dir}/"

        files = list(local_path.glob("*.parquet"))

        if not files:
            raise FileNotFoundError(
                f"No Parquet files found in {local_path}"
            )

        delete_existing_snapshot(s3_prefix)

        for file_path in files:
            s3_key = f"{s3_prefix}/{file_path.name}"

            s3.upload_file(
                str(file_path),
                BUCKET_NAME,
                s3_key
            )

            print(f"{s3_key}: Upload successful")


if __name__ == "__main__":
    upload_silver(
        city="toronto",
        snapshot_date='2026-09-16'
    )
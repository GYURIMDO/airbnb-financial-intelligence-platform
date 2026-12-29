'''
1. Find the four files in data/raw/.
2. Identify the source snapshot date.
3. Generate the correct S3 object paths.
4. Upload the original files to the Bronze layer.
5. Log successful uploads and errors.
6. Prevent accidentally uploading the same snapshot twice.
'''
import pandas as pd
from datetime import datetime
import boto3
import os
from pathlib import Path
from botocore.exceptions import ClientError
import logging


def get_snapshot_date(listings):

    scrape_ids = listings["scrape_id"].dropna().unique()

    if len(scrape_ids) != 1 or listings["scrape_id"].isna().any():
        raise ValueError("Expected exactly one scrape ID")

    scrape_id = scrape_ids[0]

    snapshot_date = datetime.strptime(
        scrape_id, "%Y%m%d%H%M%S"
    ).strftime("%Y-%m-%d")

    return snapshot_date

def upload_file(s3, bucket, local_path, s3_key):
    try:
        with local_path.open("rb") as file: # rb : read binary mode
            s3.put_object(Bucket=bucket, Key=s3_key, Body=file, IfNoneMatch="*")  # Prevent overwriting existing objects

        logging.info("Uploaded: %s", s3_key)
    except ClientError as e:
        if e.response['ResponseMetadata']['HTTPStatusCode'] == 412:
            logging.info("Already exists, skipping: %s", s3_key)
        else:
            logging.exception("Failed to upload: %s", s3_key)
            raise

def main():

    logging.basicConfig(
        level = logging.INFO,
        format = "%(asctime)s [%(levelname)s] %(message)s",
    )
    
    listings = pd.read_csv(
        "data/raw/listings.csv.gz",
        usecols=["scrape_id"], # we only need scrape_id to determine the snapshot date
        dtype={"scrape_id": str}
    )

    snapshot_date = get_snapshot_date(listings)
    
    # Generate S3 object paths
    city = "toronto"
    prefix = f"bronze/city={city}/snapshot_date={snapshot_date}"


    # connect to S3
    session = boto3.Session(profile_name="airbnb-dev", region_name="ca-central-1")
    s3 = session.client("s3")

    bucket = os.environ["AIRBNB_BUCKET"]
    raw_dir = Path("data/raw")

    # generate an object key for each file
    files = [
        "listings.csv.gz",
        "calendar.csv.gz",
        "reviews.csv.gz",
        "neighbourhoods.csv"
    ]

    for filename in files:
        local_path = raw_dir / filename
        s3_key = f"{prefix}/{filename}"
        upload_file(s3, bucket, local_path, s3_key)

    
if __name__ == "__main__":
    main()


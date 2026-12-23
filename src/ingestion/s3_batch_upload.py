
"""
PROJECT: E-Commerce Data Engineering Pipeline
STAGE: Batch ingestion - Local CSV to AWS S3 Raw Layer

This script:
1. Reads the 9 Olist CSV files from the local data/raw folder.
2. Connects to AWS using the Shreeman CLI profile.
3. Checks the S3 bucket region.
4. Uploads files to their respective S3 dataset folders.
5. Verifies every uploaded file.
"""

import boto3
from pathlib import Path
from botocore.exceptions import ClientError

# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

# Find the project root automatically.
# This script is inside src/ingestion/.
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Local directory containing the original Olist CSV files.
LOCAL_DATA_PATH = PROJECT_ROOT / "data" / "raw"

# AWS configuration
AWS_PROFILE = "shreeman"
AWS_REGION = "ap-south-1"
BUCKET_NAME = "olist-ecommerce-data-lake-project"

# All E-Commerce data will stay inside this dedicated prefix.
S3_BASE_PREFIX = "ecommerce-data-engineering/raw"

# Explicit mapping of local files to S3 dataset folders.
DATASETS = {
    "customers": "olist_customers_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


# --------------------------------------------------
# 2. CONNECT TO AWS
# --------------------------------------------------

# Use the authenticated AWS CLI profile.
session = boto3.Session(
    profile_name=AWS_PROFILE,
    region_name=AWS_REGION
)

s3 = session.client("s3")
sts = session.client("sts")

# Verify which AWS identity is being used.
identity = sts.get_caller_identity()

print("=" * 60)
print("AWS CONNECTION")
print("=" * 60)
print("AWS Account:", identity["Account"])
print("AWS User:", identity["Arn"])
print("AWS Region:", AWS_REGION)
print("S3 Bucket:", BUCKET_NAME)


# --------------------------------------------------
# 3. VERIFY BUCKET REGION
# --------------------------------------------------

bucket_location = s3.get_bucket_location(
    Bucket=BUCKET_NAME
)["LocationConstraint"]

# AWS returns None for the us-east-1 region.
actual_region = bucket_location or "us-east-1"

if actual_region != AWS_REGION:
    raise ValueError(
        f"Region mismatch! Bucket is in {actual_region}, "
        f"but script is configured for {AWS_REGION}."
    )

print("\nBucket region verified:", actual_region)


# --------------------------------------------------
# 4. VERIFY LOCAL FILES
# --------------------------------------------------

print("\n" + "=" * 60)
print("CHECKING LOCAL DATASETS")
print("=" * 60)

if not LOCAL_DATA_PATH.exists():
    raise FileNotFoundError(
        f"Local data folder not found: {LOCAL_DATA_PATH}"
    )

local_files = {}

for dataset_name, filename in DATASETS.items():

    file_path = LOCAL_DATA_PATH / filename

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Missing dataset: {file_path}"
        )

    local_files[dataset_name] = file_path

    size_mb = file_path.stat().st_size / (1024 * 1024)

    print(
        f"{dataset_name:22} | "
        f"{filename:45} | "
        f"{size_mb:.2f} MB"
    )

print("\nAll 9 local CSV files found.")


# --------------------------------------------------
# 5. UPLOAD FILES TO S3
# --------------------------------------------------

print("\n" + "=" * 60)
print("UPLOADING DATASETS TO S3 RAW LAYER")
print("=" * 60)

upload_results = []

for dataset_name, file_path in local_files.items():

    # Build the S3 object key.
    s3_key = (
        f"{S3_BASE_PREFIX}/"
        f"{dataset_name}/"
        f"{file_path.name}"
    )

    local_size = file_path.stat().st_size

    # Check whether the same object already exists.
    try:
        existing_object = s3.head_object(
            Bucket=BUCKET_NAME,
            Key=s3_key
        )

        existing_size = existing_object["ContentLength"]

        if existing_size == local_size:
            print(
                f"SKIPPED: {dataset_name} "
                f"(same-size object already exists)"
            )

            upload_results.append(
                (dataset_name, s3_key, local_size, "SKIPPED")
            )
            continue

        else:
            raise RuntimeError(
                f"Existing S3 file has a different size: {s3_key}. "
                "Please inspect it before replacing."
            )

    except ClientError as error:

        error_code = error.response.get(
            "Error", {}
        ).get("Code")

        # Continue only if the object genuinely does not exist.
        if error_code not in ["404", "NoSuchKey", "NotFound"]:
            raise

    # Upload the CSV without setting any ACL.
    s3.upload_file(
        str(file_path),
        BUCKET_NAME,
        s3_key,
        ExtraArgs={
            "ContentType": "text/csv"
        }
    )

    # Verify uploaded object using S3 metadata.
    uploaded_object = s3.head_object(
        Bucket=BUCKET_NAME,
        Key=s3_key
    )

    uploaded_size = uploaded_object["ContentLength"]

    if uploaded_size != local_size:
        raise RuntimeError(
            f"Upload verification failed for {dataset_name}"
        )

    print(
        f"SUCCESS: {dataset_name} "
        f"| {uploaded_size:,} bytes"
    )

    upload_results.append(
        (dataset_name, s3_key, uploaded_size, "UPLOADED")
    )


# --------------------------------------------------
# 6. FINAL UPLOAD REPORT
# --------------------------------------------------

print("\n" + "=" * 60)
print("FINAL S3 UPLOAD REPORT")
print("=" * 60)

for dataset, key, size, status in upload_results:

    print(
        f"{dataset:22} | "
        f"{status:10} | "
        f"{size:,} bytes"
    )

uploaded_count = sum(
    1 for result in upload_results
    if result[3] == "UPLOADED"
)

skipped_count = sum(
    1 for result in upload_results
    if result[3] == "SKIPPED"
)

print("\nTotal datasets:", len(upload_results))
print("New uploads:", uploaded_count)
print("Already present:", skipped_count)

print("\nS3 Destination:")
print(
    f"s3://{BUCKET_NAME}/{S3_BASE_PREFIX}/"
)

print("\nBATCH INGESTION COMPLETED SUCCESSFULLY!")

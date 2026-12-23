
import csv
from pathlib import Path

# 1. Locate project and raw data folder
PROJECT_PATH = Path(__file__).resolve().parents[1]
RAW_DATA_PATH = PROJECT_PATH / "data" / "raw"

# 2. Define the columns expected to identify unique records
PRIMARY_KEYS = {
    "olist_customers_dataset.csv": ["customer_id"],
    "olist_orders_dataset.csv": ["order_id"],
    "olist_order_items_dataset.csv": ["order_id", "order_item_id"],
    "olist_order_payments_dataset.csv": ["order_id", "payment_sequential"],
    "olist_products_dataset.csv": ["product_id"],
    "olist_sellers_dataset.csv": ["seller_id"],
    "product_category_name_translation.csv": ["product_category_name"]
}

# 3. Find all CSV files
csv_files = sorted(RAW_DATA_PATH.glob("*.csv"))

print("DATA QUALITY REPORT")
print("=" * 65)

for file_path in csv_files:

    print("\nFILE:", file_path.name)
    print("-" * 65)

    missing_counts = {}
    seen_keys = set()
    duplicate_key_rows = 0
    null_key_rows = 0
    total_records = 0

    key_columns = PRIMARY_KEYS.get(file_path.name)

    with open(file_path, "r", encoding="utf-8-sig", newline="") as file:

        reader = csv.DictReader(file)

        columns = reader.fieldnames

        # Initialize missing-value counters
        for column in columns:
            missing_counts[column] = 0

        for row in reader:
            total_records += 1

            # 4. Check missing values
            for column in columns:
                value = row[column]

                if value is None or value.strip() == "":
                    missing_counts[column] += 1

            # 5. Check duplicate primary-key combinations
            if key_columns:
                key = tuple(row[column] for column in key_columns)

                if any(value is None or value.strip() == "" for value in key):
                    null_key_rows += 1

                elif key in seen_keys:
                    duplicate_key_rows += 1

                else:
                    seen_keys.add(key)

    print("Total records:", total_records)

    print("\nMissing values:")
    found_missing = False

    for column, count in missing_counts.items():
        if count > 0:
            found_missing = True
            percentage = (count / total_records) * 100
            print(f"{column}: {count} ({percentage:.2f}%)")

    if not found_missing:
        print("No missing values found.")

    print("\nDuplicate key rows:", duplicate_key_rows)
    print("Rows with missing key values:", null_key_rows)

    if not key_columns:
        print("Primary-key uniqueness check: Not configured for this file.")

print("\n" + "=" * 65)
print("DATA QUALITY CHECK COMPLETED")


import csv
from pathlib import Path

# 1. Locate our raw data folder
PROJECT_PATH = Path(__file__).resolve().parents[1]
RAW_DATA_PATH = PROJECT_PATH / "data" / "raw"

# 2. Find all CSV files
csv_files = list(RAW_DATA_PATH.glob("*.csv"))

print("Total CSV files:", len(csv_files))

# 3. Inspect each CSV file
for file_path in csv_files:

    print("\n" + "=" * 60)
    print("FILE:", file_path.name)

    with open(file_path, "r", encoding="utf-8-sig", newline="") as file:

        reader = csv.DictReader(file)

        columns = reader.fieldnames
        print("\nColumns:", columns)

        total_records = 0
        first_five_records = []

        for row in reader:
            total_records += 1

            if len(first_five_records) < 5:
                first_five_records.append(row)

        print("Total records:", total_records)

        print("\nFirst 5 records:")
        for record in first_five_records:
            print(record)

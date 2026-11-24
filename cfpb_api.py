import requests
import json
from pathlib import Path
from datetime import datetime, date, timedelta, timezone

# Configuration
url = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
folder = Path("/Volumes/workspace/default/cfpb_raw")

day = date(2026, 10, 31)
target_bytes = 2 * 1024**3  # 2 GiB
batch_size = 10000

folder.mkdir(parents=True, exist_ok=True)

# Calculate total size of JSONL files
def get_total_size():
    return sum(f.stat().st_size for f in folder.glob("complaints_*.jsonl"))

# Loop backward one day at a time
while get_total_size() < target_bytes:

    print(f"\nProcessing: {day}")

    records = []
    cursor = None
    page = 1

    # Retrieve all records for the day
    while True:
        params = {
            "date_received_min": day.isoformat(),
            "date_received_max": (day + timedelta(days=1)).isoformat(),
            "size": batch_size,
            "sort": "created_date_desc",
            "no_aggs": "true"
        }

        if cursor is not None:
            params["frm"] = batch_size
            params["page"] = page
            params["search_after"] = cursor

        response = requests.get(url, params=params, timeout=(30, 300))
        response.raise_for_status()

        data = response.json()
        batch = data["hits"]["hits"]

        records.extend(batch)

        print(f"Retrieved {len(records):,} records")

        if len(batch) < batch_size:
            break

        # Cursor for the next page
        sort_values = batch[-1]["sort"]
        cursor = f"{sort_values[0]}_{sort_values[1]}"
        page += 1

    # Save records to Databricks volume
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    file_path = folder / f"complaints_{day}_{timestamp}.jsonl"

    with open(file_path, "w") as f:
        for record in records:
            f.write(json.dumps(record["_source"]) + "\n")

    print(f"Saved: {file_path}")
    print(f"Records collected: {len(records):,}")
    print(f"Total size: {get_total_size() / 1024**3:.2f} GiB")

    # Move backward one day
    day -= timedelta(days=1)

print("\nIngestion complete!")
print(f"Total downloaded: {get_total_size() / 1024**3:.2f} GiB")
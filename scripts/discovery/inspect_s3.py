"""Discovery: layout and schema of the course S3 bucket (cde-capstone-project)."""

import io
import json
from collections import defaultdict

import boto3
import pyarrow.compute as pc
import pyarrow.parquet as pq

PROFILE = None  # None = default AWS profile
BUCKET = "cde-capstone-project"

s3 = boto3.Session(profile_name=PROFILE, region_name="eu-central-1").client("s3")

# 1. Every Parquet key, grouped by dataset (cdebite/<dataset>/year=.../...)
keys_by_dataset = defaultdict(list)
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
    for obj in page.get("Contents", []):
        key = obj["Key"]
        if key.endswith(".parquet"):
            parts = key.split("/")
            dataset = parts[1] if len(parts) > 2 else parts[0]
            keys_by_dataset[dataset].append(key)

for dataset, keys in sorted(keys_by_dataset.items()):
    keys.sort()
    print(f"\n{'=' * 70}\n{dataset}  ->  {len(keys)} parquet files")
    print("first key:", keys[0])
    print("last key: ", keys[-1])

    # 2. Schema and sample rows from the first file
    body = s3.get_object(Bucket=BUCKET, Key=keys[0])["Body"].read()
    table = pq.read_table(io.BytesIO(body))
    print("\nschema:")
    for field in table.schema:
        print(f"    {field.name}: {field.type}")
    print(f"\nrows in first file: {table.num_rows}")
    if table.num_rows:
        print(table.slice(0, 3).to_pandas().to_string(max_colwidth=60))

    # 3. App events: event types and the keys inside event_properties (JSON text)
    if "event_name" in table.column_names:
        print("\nevent_name counts (first file):")
        for row in pc.value_counts(table["event_name"]).to_pylist():
            print(f"    {row['values']}: {row['counts']}")
        seen = set()
        for name, props in zip(
            table["event_name"].to_pylist(), table["event_properties"].to_pylist(), strict=True
        ):
            if props:
                seen.update(f"{name}.{k}" for k in json.loads(props))
        print("\nevent_properties keys seen:", sorted(seen))

"""Generate synthetic, usage-driven infra-capacity metrics for the
capacity-planning forecasting track.

Unlike the event simulator (Stage 1), there's no live system to mirror here
- this derives daily CPU/memory utilization per synthetic "service" directly
from the REAL business volume already in curated/features/product_week/, so
the correlation between business load and infra load is genuine rather than
independent noise. Writes raw JSON directly to S3, one file per service per
day, mirroring raw/events/'s date-partitioned layout.
"""

import argparse
import json
import math
import os
import random
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta

import boto3
from botocore.config import Config

AWS_PROFILE = "northwind"
# Must be set before pyarrow's S3 filesystem is touched - it resolves
# credentials via the AWS SDK's default chain, which only picks up a named
# profile (rather than default/anonymous/instance-role credentials) via
# this environment variable, not via a boto3.Session() passed separately.
os.environ.setdefault("AWS_PROFILE", AWS_PROFILE)

import pyarrow.dataset as ds  # noqa: E402  (must import after AWS_PROFILE is set)

BUCKET_NAME = "northwind-case-study-ml-ai-engineering"
CURATED_BUSINESS_PATH = "curated/features/product_week"
RAW_INFRA_PREFIX = "raw/infra_metrics"

PRODUCT_TO_SERVICE = {
    "prod_orbit": "orbit-service",
    "prod_ledger": "ledger-service",
    "prod_pulse": "pulse-service",
}

# Load-score weights: subscriptions/cancellations trigger heavier backend
# workflows (provisioning, billing, offboarding) than a trial ping or an
# incremental seat add.
LOAD_WEIGHTS = {
    "new_trials": 1.0,
    "new_subscriptions": 3.0,
    "seats_added": 0.5,
    "cancellations": 2.0,
}

BASELINE_UTIL = 20.0
MAX_UTIL = 92.0
SATURATION_K = 3.0
TREND_PCT_PER_WEEK = 0.04
WEEKLY_NOISE_SD = 1.5
DAILY_NOISE_SD = 1.5

BASE_UNITS = 4
MIN_UNITS = 2
MAX_UNITS = 40
TARGET_UTIL_PCT = 65.0
REVIEW_CADENCE_WEEKS = 4

MAX_WORKERS = 16


def read_business_weekly():
    dataset = ds.dataset(
        f"s3://{BUCKET_NAME}/{CURATED_BUSINESS_PATH}/",
        format="parquet",
        partitioning="hive",
    )
    df = dataset.to_table().to_pandas()
    df["week_start"] = pd_to_datetime(df["week_start"])
    return df.sort_values(["product_id", "week_start"]).reset_index(drop=True)


def pd_to_datetime(series):
    import pandas as pd

    return pd.to_datetime(series)


def clip(value, lo, hi):
    return max(lo, min(hi, value))


def compute_load_score(row):
    return sum(LOAD_WEIGHTS[col] * row[col] for col in LOAD_WEIGHTS)


def generate_service_series(product_id, service_id, product_weeks):
    """product_weeks: DataFrame slice for this product, sorted by week_start."""
    loads = [compute_load_score(row) for _, row in product_weeks.iterrows()]
    min_load, max_load = min(loads), max(loads)
    load_range = max(max_load - min_load, 1e-9)

    records = []
    current_units = BASE_UNITS
    trailing_util = []
    weeks_since_review = REVIEW_CADENCE_WEEKS

    for week_index, ((_, row), load) in enumerate(zip(product_weeks.iterrows(), loads)):
        normalized_load = clip((load - min_load) / load_range, 0.0, 1.0)

        avg_cpu_pct = (
            BASELINE_UTIL
            + (MAX_UTIL - BASELINE_UTIL) * (1 - math.exp(-SATURATION_K * normalized_load))
            + TREND_PCT_PER_WEEK * week_index
            + clip(random.gauss(0, WEEKLY_NOISE_SD), -5, 5)
        )
        avg_cpu_pct = clip(avg_cpu_pct, 5, 98)
        avg_mem_pct = clip(0.7 * avg_cpu_pct + 25 + random.gauss(0, 2.0), 10, 95)

        # Capacity decision for THIS week depends only on TRAILING (prior)
        # weeks' realized utilization - never this week's own avg_cpu_pct -
        # so it's non-circular and safe as a same-week training feature.
        if weeks_since_review >= REVIEW_CADENCE_WEEKS and trailing_util:
            trailing_avg = sum(trailing_util[-REVIEW_CADENCE_WEEKS:]) / min(
                len(trailing_util), REVIEW_CADENCE_WEEKS
            )
            current_units = int(
                clip(math.ceil(current_units * trailing_avg / TARGET_UTIL_PCT), MIN_UNITS, MAX_UNITS)
            )
            weeks_since_review = 0
        capacity_units_provisioned = current_units
        trailing_util.append(avg_cpu_pct)
        weeks_since_review += 1

        week_start = row["week_start"]
        for day_offset in range(7):
            day = week_start + timedelta(days=day_offset)
            day_cpu = clip(avg_cpu_pct + random.gauss(0, DAILY_NOISE_SD), 5, 98)
            day_mem = clip(avg_mem_pct + random.gauss(0, DAILY_NOISE_SD), 10, 95)
            records.append(
                {
                    "service_id": service_id,
                    "product_id": product_id,
                    "date": day.strftime("%Y-%m-%d"),
                    "timestamp": day.strftime("%Y-%m-%dT00:00:00Z"),
                    "avg_cpu_pct": round(day_cpu, 2),
                    "avg_mem_pct": round(day_mem, 2),
                    "capacity_units_provisioned": capacity_units_provisioned,
                }
            )
    return records


def s3_key_for(record):
    d = record["date"]
    yyyy, mm, dd = d.split("-")
    return f"{RAW_INFRA_PREFIX}/{record['service_id']}/{yyyy}/{mm}/{dd}/metrics-{uuid.uuid4().hex[:8]}.json"


def upload_record(s3, record):
    key = s3_key_for(record)
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=json.dumps(record).encode("utf-8"),
        ContentType="application/json",
    )
    return key


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    business = read_business_weekly()
    print(f"Loaded {len(business)} business weekly rows across {business['product_id'].nunique()} products")

    all_records = []
    for product_id, service_id in PRODUCT_TO_SERVICE.items():
        product_weeks = business[business["product_id"] == product_id].sort_values("week_start")
        records = generate_service_series(product_id, service_id, product_weeks)
        all_records.extend(records)
        print(f"{service_id}: {len(product_weeks)} weeks -> {len(records)} daily records")

    print(f"\nTotal records generated: {len(all_records)}")

    if args.dry_run:
        print("Dry run - not uploading.")
        return

    session = boto3.Session(profile_name=AWS_PROFILE)
    s3 = session.client("s3", config=Config(max_pool_connections=MAX_WORKERS + 4))

    print(f"Uploading with {MAX_WORKERS} concurrent workers...")
    uploaded = 0
    failed = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(upload_record, s3, r): r for r in all_records}
        for fut in as_completed(futures):
            try:
                fut.result()
                uploaded += 1
                if uploaded % 500 == 0:
                    print(f"  uploaded {uploaded}/{len(all_records)}")
            except Exception as e:
                failed.append((futures[fut], str(e)))
                print(f"  FAILED: {futures[fut]['service_id']}/{futures[fut]['date']} - {e}")

    print(f"\nDone. Uploaded {uploaded}/{len(all_records)}. Failed: {len(failed)}.")


if __name__ == "__main__":
    main()

"""Per-entity raw (ds, y) series export for the two per-entity algorithm
families (Prophet, SARIMAX) - unlike the pooled models, these fit one
series per entity and do their own internal trend/seasonality modeling, so
they need the RAW target (no OLS detrending) and no one-hot/feature columns.

Uses the identical chronological cutoff logic as prepare_training_data.py
(same --test-weeks/--val-weeks defaults) so both scripts produce the same
split boundaries when run against the same curated data - this is simple
enough to duplicate directly rather than refactor prepare_training_data.py
into a shared importable module for one shared helper.
"""

import argparse
import json
import os

os.environ.setdefault("AWS_PROFILE", "northwind")

import boto3
import pandas as pd
import pyarrow.dataset as ds


def load_config(path):
    with open(path) as f:
        return json.load(f)


def read_curated(s3_path):
    dataset = ds.dataset(s3_path, format="parquet", partitioning="hive")
    df = dataset.to_table().to_pandas()
    df["week_start"] = pd.to_datetime(df["week_start"])
    return df


def upload_file(s3, local_path, s3_prefix, filename):
    bucket, key_prefix = s3_prefix.replace("s3://", "").split("/", 1)
    key = f"{key_prefix.rstrip('/')}/{filename}"
    s3.upload_file(local_path, bucket, key)
    return f"s3://{bucket}/{key}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--test-weeks", type=int, default=8)
    parser.add_argument("--val-weeks", type=int, default=12)
    parser.add_argument("--work-dir", default="work")
    args = parser.parse_args()

    config = load_config(args.config)
    track = config["track"]
    entity_col = config["entity_id_column"]
    target_col = config["target_column"]

    df = read_curated(config["curated_s3_path"])
    print(f"[{track}] loaded {len(df)} rows across {df[entity_col].nunique()} entities")

    # Same still-in-progress-week exclusion as prepare_training_data.py -
    # duplicated here for the same reason the split logic itself is
    # duplicated (see module docstring).
    now = pd.Timestamp.now()
    before_partial = len(df)
    df = df[df["week_start"] + pd.Timedelta(days=7) <= now].copy()
    print(f"[{track}] dropped {before_partial - len(df)} rows from still-in-progress week(s) -> {len(df)} rows")

    distinct_weeks = sorted(df["week_start"].unique())
    n_weeks = len(distinct_weeks)
    test_weeks = set(distinct_weeks[n_weeks - args.test_weeks:])
    val_weeks = set(distinct_weeks[n_weeks - args.test_weeks - args.val_weeks: n_weeks - args.test_weeks])
    train_weeks = set(distinct_weeks[: n_weeks - args.test_weeks - args.val_weeks])

    splits = {
        "train": df[df["week_start"].isin(train_weeks)],
        "validation": df[df["week_start"].isin(val_weeks)],
        "test": df[df["week_start"].isin(test_weeks)],
    }

    session = boto3.Session(profile_name="northwind")
    s3 = session.client("s3")

    raw_series_prefix = config["training_s3_prefix"].rstrip("/") + "/raw_series"
    local_root = os.path.join(args.work_dir, f"{track}_raw_series")

    manifest = {"track": track, "entities": {}}
    for entity_id in sorted(df[entity_col].unique()):
        entity_uris = {}
        for split_name, split_df in splits.items():
            entity_split = (
                split_df[split_df[entity_col] == entity_id]
                .sort_values("week_start")[["week_start", target_col]]
                .rename(columns={"week_start": "ds", target_col: "y"})
            )
            local_dir = os.path.join(local_root, split_name)
            os.makedirs(local_dir, exist_ok=True)
            local_path = os.path.join(local_dir, f"{entity_id}.csv")
            entity_split.to_csv(local_path, index=False)  # header kept - ds,y column names needed by Prophet
            s3_uri = upload_file(s3, local_path, f"{raw_series_prefix}/{split_name}", f"{entity_id}.csv")
            entity_uris[split_name] = {"s3_uri": s3_uri, "rows": len(entity_split)}
        manifest["entities"][entity_id] = entity_uris
        print(f"[{track}] {entity_id}: train={entity_uris['train']['rows']} "
              f"validation={entity_uris['validation']['rows']} test={entity_uris['test']['rows']}")

    manifest["raw_series_s3_prefix"] = raw_series_prefix
    manifest_path = os.path.join(args.work_dir, f"{track}_raw_series_manifest.json")
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2)
    print(f"[{track}] wrote manifest -> {manifest_path}")


if __name__ == "__main__":
    main()

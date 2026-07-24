"""Chronological train/validation/test split + SageMaker-XGBoost-ready CSV
export, shared by both forecasting tracks via --config.

Split is a SINGLE GLOBAL time cutoff across the whole pooled dataset (never
per-entity independent cutoffs) - the last N distinct calendar weeks become
test, the preceding M become validation, everything earlier becomes train.
Every entity's row for a given week lands in the same split as every other
entity's row for that same week.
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


def one_hot_entity(df, entity_col):
    dummies = pd.get_dummies(df[entity_col], prefix=entity_col, drop_first=True)
    dummy_cols = list(dummies.columns)
    return pd.concat([df, dummies], axis=1), dummy_cols


def write_csv_no_header(df, columns, local_path):
    df[columns].to_csv(local_path, index=False, header=False)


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
    parser.add_argument("--work-dir", default=".")
    args = parser.parse_args()

    config = load_config(args.config)
    track = config["track"]
    entity_col = config["entity_id_column"]
    target_col = config["target_column"]
    feature_cols = config["feature_columns"]
    lag_col = config["leakage_lag_column"]

    df = read_curated(config["curated_s3_path"])
    print(f"[{track}] loaded {len(df)} rows across {df[entity_col].nunique()} entities")

    # Drop first-week-per-entity rows (null lag features) - SageMaker's
    # built-in XGBoost CSV mode doesn't accept blank/NaN cells.
    before = len(df)
    df = df[df[lag_col].notna()].copy()
    print(f"[{track}] dropped {before - len(df)} null-lag (first week) rows -> {len(df)} rows")

    df, dummy_cols = one_hot_entity(df, entity_col)
    all_feature_cols = feature_cols + dummy_cols

    # Single global time cutoff across the WHOLE pooled dataset.
    distinct_weeks = sorted(df["week_start"].unique())
    n_weeks = len(distinct_weeks)
    test_weeks = set(distinct_weeks[n_weeks - args.test_weeks :])
    val_weeks = set(distinct_weeks[n_weeks - args.test_weeks - args.val_weeks : n_weeks - args.test_weeks])
    train_weeks = set(distinct_weeks[: n_weeks - args.test_weeks - args.val_weeks])

    splits = {
        "train": df[df["week_start"].isin(train_weeks)].sort_values(["week_start", entity_col]),
        "validation": df[df["week_start"].isin(val_weeks)].sort_values(["week_start", entity_col]),
        "test": df[df["week_start"].isin(test_weeks)].sort_values(["week_start", entity_col]),
    }

    session = boto3.Session(profile_name="northwind")
    s3 = session.client("s3")

    manifest = {"track": track, "splits": {}}
    csv_columns = [target_col] + all_feature_cols
    for split_name, split_df in splits.items():
        # XGBoost requires numeric-only columns; booleans (is_launch_week,
        # one-hot dummies) cast cleanly to 0/1.
        numeric_df = split_df.copy()
        for col in csv_columns:
            if numeric_df[col].dtype == bool:
                numeric_df[col] = numeric_df[col].astype(int)

        local_path = os.path.join(args.work_dir, f"{track}_{split_name}.csv")
        write_csv_no_header(numeric_df, csv_columns, local_path)
        s3_uri = upload_file(s3, local_path, config["training_s3_prefix"].rstrip("/") + f"/{split_name}", f"{split_name}.csv")

        manifest["splits"][split_name] = {
            "rows": len(split_df),
            "min_week": str(split_df["week_start"].min().date()) if len(split_df) else None,
            "max_week": str(split_df["week_start"].max().date()) if len(split_df) else None,
            "s3_uri": s3_uri,
        }
        print(f"[{track}] {split_name}: {len(split_df)} rows, weeks {manifest['splits'][split_name]['min_week']} -> {manifest['splits'][split_name]['max_week']} -> {s3_uri}")

    manifest["feature_columns_in_order"] = all_feature_cols
    manifest["target_column"] = target_col
    manifest_path = os.path.join(args.work_dir, f"{track}_split_manifest.json")
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2)
    print(f"[{track}] wrote manifest -> {manifest_path}")


if __name__ == "__main__":
    main()

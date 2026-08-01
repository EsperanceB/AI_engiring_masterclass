"""Chronological train/validation/test split + SageMaker-XGBoost-ready CSV
export, shared by both forecasting tracks via --config.

Split is a SINGLE GLOBAL time cutoff across the whole pooled dataset (never
per-entity independent cutoffs) - the last N distinct calendar weeks become
test, the preceding M become validation, everything earlier becomes train.
Every entity's row for a given week lands in the same split as every other
entity's row for that same week.

LINEAR-TREND + XGBOOST-RESIDUAL HYBRID: a chronological split means the test
weeks are, by construction, the most recent - and both tracks' targets carry
a genuine, still-rising trend across the full history. Gradient-boosted
trees cannot extrapolate a prediction beyond the range of target values seen
in training (leaf values are bounded by training residual means), so feeding
XGBoost the raw target caps its output near the training range regardless of
how obviously the trend continues. A plain linear model CAN extrapolate
(it's just evaluating a line beyond its fitted domain), so a linear
trend (week_index + entity fixed effects) is fit on TRAIN ONLY, then
XGBoost is trained on the DETRENDED residual (target - trend_pred), which is
much closer to stationary/bounded - exactly what tree ensembles are good at.
At evaluation time the trend prediction is added back to XGBoost's residual
prediction to recover the final forecast in the original scale.
"""

import argparse
import json
import os

os.environ.setdefault("AWS_PROFILE", "northwind")

import boto3
import numpy as np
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


def fit_linear_trend(train_df, target_col, week_index_col, dummy_cols):
    """OLS fit on TRAIN rows only: target ~ intercept + week_index + entity
    dummies (shared slope, entity-specific intercepts - reasonable given all
    entities share the same underlying growth-trend generator). Returns the
    fitted coefficient vector and the column order it applies to, so the
    exact same design-matrix construction can be reapplied to val/test rows
    for prediction (extrapolation) without ever re-fitting on them."""
    design_cols = [week_index_col] + dummy_cols
    X = np.column_stack([np.ones(len(train_df))] + [train_df[c].astype(float).values for c in design_cols])
    y = train_df[target_col].astype(float).values
    coefficients, *_ = np.linalg.lstsq(X, y, rcond=None)
    return coefficients, design_cols


def predict_linear_trend(df, coefficients, design_cols):
    X = np.column_stack([np.ones(len(df))] + [df[c].astype(float).values for c in design_cols])
    return X @ coefficients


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

    # The event simulator ingests continuously, so the curated ETL's most
    # recent week(s) can still be mid-week (partially accrued) at the moment
    # this script runs, giving an artificially low total that isn't a real
    # week-over-week drop. Confirmed directly: business's last curated week
    # had new_subscriptions collapse to ~13-17 (vs 300-600 the week before)
    # purely because that week hadn't finished yet. Only keep weeks that
    # have fully elapsed (week_start + 7 days <= now).
    now = pd.Timestamp.now()
    before_partial = len(df)
    df = df[df["week_start"] + pd.Timedelta(days=7) <= now].copy()
    print(f"[{track}] dropped {before_partial - len(df)} rows from still-in-progress week(s) -> {len(df)} rows")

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

    # week_index: ordinal rank of each distinct week across the FULL series
    # (0 = earliest). Used only as the linear trend model's regressor, not
    # fed to XGBoost as a feature - it exists purely so the linear component
    # can extrapolate; XGBoost still sees the same feature set as before,
    # now applied to the detrended residual.
    week_index_map = {week: i for i, week in enumerate(distinct_weeks)}
    df["week_index"] = df["week_start"].map(week_index_map)

    splits = {
        "train": df[df["week_start"].isin(train_weeks)].sort_values(["week_start", entity_col]),
        "validation": df[df["week_start"].isin(val_weeks)].sort_values(["week_start", entity_col]),
        "test": df[df["week_start"].isin(test_weeks)].sort_values(["week_start", entity_col]),
    }

    # Fit the linear trend on TRAIN ONLY, then apply (extrapolate) it to all
    # three splits - this is the one and only place leakage could sneak in,
    # and it can't: the coefficients are estimated exclusively from rows
    # strictly before the validation/test windows.
    trend_coefficients, trend_design_cols = fit_linear_trend(splits["train"], target_col, "week_index", dummy_cols)
    for split_name, split_df in splits.items():
        split_df["trend_pred"] = predict_linear_trend(split_df, trend_coefficients, trend_design_cols)
        split_df["detrended_target"] = split_df[target_col] - split_df["trend_pred"]
    print(f"[{track}] linear trend coefficients (intercept, week_index, {', '.join(dummy_cols)}): "
          f"{[round(c, 4) for c in trend_coefficients]}")

    session = boto3.Session(profile_name="northwind")
    s3 = session.client("s3")

    manifest = {"track": track, "splits": {}, "trend_model": {
        "coefficients": list(trend_coefficients),
        "design_columns": trend_design_cols,
    }}
    for split_name, split_df in splits.items():
        # Train/validation feed SageMaker training directly: target column
        # is the DETRENDED residual, so XGBoost only ever has to model a
        # much closer-to-stationary signal. Test keeps the TRUE original
        # target (unchanged consumer contract for evaluate_and_register.py)
        # - its trend_pred is exported separately, added back to the
        # model's residual prediction at evaluation time.
        target_for_csv = "detrended_target" if split_name in ("train", "validation") else target_col
        csv_columns = [target_for_csv] + all_feature_cols

        numeric_df = split_df.copy()
        for col in csv_columns:
            if numeric_df[col].dtype == bool:
                numeric_df[col] = numeric_df[col].astype(int)

        local_path = os.path.join(args.work_dir, f"{track}_{split_name}.csv")
        write_csv_no_header(numeric_df, csv_columns, local_path)
        s3_uri = upload_file(s3, local_path, config["training_s3_prefix"].rstrip("/") + f"/{split_name}", f"{split_name}.csv")

        if split_name == "test":
            trend_path = os.path.join(args.work_dir, f"{track}_test_trend.csv")
            split_df[["trend_pred"]].to_csv(trend_path, index=False, header=False)
            print(f"[{track}] wrote test trend predictions -> {trend_path} (added back to XGBoost's residual prediction at eval time)")

            # Row-identity companion file: pooled models (XGBoost/LightGBM/
            # sklearn) predict directly on test.csv's feature matrix and
            # inherit its row order automatically, but per-entity models
            # (Prophet/SARIMAX) produce forecasts keyed by (entity, date) -
            # this lets their predictions be reassembled into the exact
            # same 24-row order as test.csv for a fair, row-aligned
            # comparison. Purely additive: does not change test.csv itself.
            index_path = os.path.join(args.work_dir, f"{track}_test_index.csv")
            split_df[[entity_col, "week_start"]].to_csv(index_path, index=False, header=False)
            print(f"[{track}] wrote test row index -> {index_path} (entity_id, week_start per row, same order as test.csv)")

        manifest["splits"][split_name] = {
            "rows": len(split_df),
            "min_week": str(split_df["week_start"].min().date()) if len(split_df) else None,
            "max_week": str(split_df["week_start"].max().date()) if len(split_df) else None,
            "s3_uri": s3_uri,
            "target_column_in_csv": target_for_csv,
        }
        print(f"[{track}] {split_name}: {len(split_df)} rows, weeks {manifest['splits'][split_name]['min_week']} -> {manifest['splits'][split_name]['max_week']} -> {s3_uri} (target={target_for_csv})")

    manifest["feature_columns_in_order"] = all_feature_cols
    manifest["target_column"] = target_col
    manifest_path = os.path.join(args.work_dir, f"{track}_split_manifest.json")
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2)
    print(f"[{track}] wrote manifest -> {manifest_path}")


if __name__ == "__main__":
    main()

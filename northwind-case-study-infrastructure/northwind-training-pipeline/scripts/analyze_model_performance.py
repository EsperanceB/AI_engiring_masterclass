"""Deep diagnostic analysis for the model-performance report: reloads both
tracks' registered models, recomputes metrics precisely, characterizes the
train/test target distributions, and locates the backfill/live-ingestion
boundary within the test window.
"""

import json
import math
import os
import tarfile
import tempfile

os.environ.setdefault("AWS_PROFILE", "northwind")
os.environ.setdefault("SAGEMAKER_SUPPRESS_V2_WARNING", "1")

import boto3
import numpy as np
import pandas as pd
import pyarrow.dataset as ds
import xgboost as xgb

REGION = "eu-west-2"
WORK_DIR = "work"

TRACKS = {
    "business": {
        "curated_s3_path": "s3://northwind-case-study-ml-ai-engineering/curated/features/product_week/",
        "entity_col": "product_id",
        "target_col": "new_subscriptions",
        "tuning_job": "northwind-business-260726-1403",
    },
    "infra": {
        "curated_s3_path": "s3://northwind-case-study-ml-ai-engineering/curated/features/infra_capacity_week/",
        "entity_col": "service_id",
        "target_col": "avg_cpu_pct",
        "tuning_job": "northwind-infra-260727-1206",
    },
}


def parse_s3_uri(uri):
    bucket, key = uri.replace("s3://", "").split("/", 1)
    return bucket, key


def load_booster(session, model_s3_uri):
    s3 = session.client("s3")
    bucket, key = parse_s3_uri(model_s3_uri)
    with tempfile.TemporaryDirectory() as tmp:
        tar_path = os.path.join(tmp, "model.tar.gz")
        s3.download_file(bucket, key, tar_path)
        with tarfile.open(tar_path) as tar:
            tar.extractall(tmp, filter="data")
        model_file = [f for f in os.listdir(tmp) if "xgboost" in f.lower() or f.endswith(".model") or f.endswith(".bin")][0]
        booster = xgb.Booster()
        booster.load_model(os.path.join(tmp, model_file))
    return booster


def rmse(y_true, y_pred):
    return math.sqrt(np.mean((np.asarray(y_true) - np.asarray(y_pred)) ** 2))


def mae(y_true, y_pred):
    return float(np.mean(np.abs(np.asarray(y_true) - np.asarray(y_pred))))


def r_squared(y_true, y_pred):
    y_true = np.asarray(y_true)
    ss_res = np.sum((y_true - np.asarray(y_pred)) ** 2)
    ss_tot = np.sum((y_true - np.mean(y_true)) ** 2)
    return 1 - ss_res / ss_tot


def main():
    session = boto3.Session(profile_name="northwind", region_name=REGION)
    sm = session.client("sagemaker")

    results = {}

    for track, cfg in TRACKS.items():
        print(f"\n{'='*70}\n{track.upper()} TRACK\n{'='*70}")

        # Full curated series with week_start visible, for distribution/boundary analysis
        dataset = ds.dataset(cfg["curated_s3_path"], format="parquet", partitioning="hive")
        full_df = dataset.to_table().to_pandas()
        full_df["week_start"] = pd.to_datetime(full_df["week_start"])
        full_df = full_df.sort_values(["week_start", cfg["entity_col"]])

        with open(os.path.join(WORK_DIR, f"{track}_split_manifest.json")) as f:
            manifest = json.load(f)
        test_min_week = pd.Timestamp(manifest["splits"]["test"]["min_week"])
        test_max_week = pd.Timestamp(manifest["splits"]["test"]["max_week"])
        train_max_week = pd.Timestamp(manifest["splits"]["train"]["max_week"])

        train_target = full_df[full_df["week_start"] <= train_max_week][cfg["target_col"]]
        test_target = full_df[(full_df["week_start"] >= test_min_week) & (full_df["week_start"] <= test_max_week)][cfg["target_col"]]

        print(f"TRAIN target ({cfg['target_col']}): n={len(train_target)}, min={train_target.min():.3f}, "
              f"max={train_target.max():.3f}, mean={train_target.mean():.3f}, std={train_target.std():.3f}")
        print(f"TEST  target ({cfg['target_col']}): n={len(test_target)}, min={test_target.min():.3f}, "
              f"max={test_target.max():.3f}, mean={test_target.mean():.3f}, std={test_target.std():.3f}")
        print(f"TEST max / TRAIN max ratio: {test_target.max() / train_target.max():.3f}")
        print(f"Fraction of TEST rows exceeding TRAIN max: "
              f"{(test_target > train_target.max()).mean():.3f}")

        # Per-week test target detail, to locate the backfill/live boundary
        per_week = full_df[(full_df["week_start"] >= test_min_week) & (full_df["week_start"] <= test_max_week)]
        weekly_mean = per_week.groupby("week_start")[cfg["target_col"]].agg(["mean", "min", "max"])
        print("\nPer-week TEST target (mean/min/max across entities):")
        print(weekly_mean.to_string())

        # Reload best model, predict on test, compute precise metrics
        tuning_desc = sm.describe_hyper_parameter_tuning_job(HyperParameterTuningJobName=cfg["tuning_job"])
        best = tuning_desc["BestTrainingJob"]
        job_desc = sm.describe_training_job(TrainingJobName=best["TrainingJobName"])
        model_s3_uri = job_desc["ModelArtifacts"]["S3ModelArtifacts"]
        booster = load_booster(session, model_s3_uri)

        # Hybrid model: test.csv keeps the TRUE target (unchanged contract),
        # but the booster only ever predicts the DETRENDED residual - add
        # the held-out linear trend prediction back to recover the forecast
        # in the original scale, matching evaluate_and_register.py exactly.
        test_csv = pd.read_csv(os.path.join(WORK_DIR, f"{track}_test.csv"), header=None)
        y_test = test_csv.iloc[:, 0].values
        X_test = test_csv.iloc[:, 1:].values
        residual_pred = booster.predict(xgb.DMatrix(X_test))
        trend_pred = pd.read_csv(os.path.join(WORK_DIR, f"{track}_test_trend.csv"), header=None).iloc[:, 0].values
        y_pred = residual_pred + trend_pred

        residuals = y_pred - y_test
        test_rmse = rmse(y_test, y_pred)
        test_mae = mae(y_test, y_pred)
        test_r2 = r_squared(y_test, y_pred)
        bias = float(np.mean(residuals))

        naive_pred = test_csv.iloc[:, 1 + manifest["feature_columns_in_order"].index(
            "new_subs_4wk_avg" if track == "business" else "lag_1_avg_cpu_pct"
        )].values
        naive_rmse = rmse(y_test, naive_pred)

        # Correlation of |residual| with row index (proxy for recency within test window)
        row_idx = np.arange(len(residuals))
        recency_corr = np.corrcoef(row_idx, np.abs(residuals))[0, 1]

        print(f"\nHybrid prediction range on TEST: min={y_pred.min():.3f}, max={y_pred.max():.3f} "
              f"(residual component: [{residual_pred.min():.3f}, {residual_pred.max():.3f}], "
              f"trend component: [{trend_pred.min():.3f}, {trend_pred.max():.3f}])")
        print(f"TRAIN target max was: {train_target.max():.3f} (final hybrid max prediction {y_pred.max():.3f} "
              f"is {'<=' if y_pred.max() <= train_target.max()*1.05 else '> train max - trend extrapolation is contributing'})")
        print(f"Test RMSE={test_rmse:.4f}  MAE={test_mae:.4f}  R^2={test_r2:.4f}  Bias(mean residual)={bias:.4f}")
        print(f"Naive-persistence baseline RMSE={naive_rmse:.4f}")
        print(f"Correlation(row_index, |residual|) = {recency_corr:.4f} (positive => errors grow toward recent/test-end rows)")

        results[track] = {
            "train_target": {"n": len(train_target), "min": float(train_target.min()), "max": float(train_target.max()),
                              "mean": float(train_target.mean()), "std": float(train_target.std())},
            "test_target": {"n": len(test_target), "min": float(test_target.min()), "max": float(test_target.max()),
                             "mean": float(test_target.mean()), "std": float(test_target.std())},
            "test_rmse": test_rmse, "test_mae": test_mae, "test_r2": test_r2, "bias": bias,
            "naive_rmse": naive_rmse,
            "pred_min": float(y_pred.min()), "pred_max": float(y_pred.max()),
            "recency_corr": float(recency_corr),
            "weekly_test_detail": weekly_mean.reset_index().assign(
                week_start=lambda d: d["week_start"].dt.strftime("%Y-%m-%d")
            ).to_dict("records"),
        }

    with open(os.path.join(WORK_DIR, "performance_analysis.json"), "w") as f:
        json.dump(results, f, indent=2)
    print(f"\nWrote {WORK_DIR}/performance_analysis.json")


if __name__ == "__main__":
    main()

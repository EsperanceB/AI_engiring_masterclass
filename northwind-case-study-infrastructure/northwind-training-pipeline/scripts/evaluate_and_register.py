"""Evaluate a completed HPO tuning job's best training job exactly once
against the held-out test set, then register it in the Model Registry
with a manual-approval gate (never auto-approved).

The registered XGBoost artifact predicts a DETRENDED residual (see
prepare_training_data.py's linear-trend + XGBoost-residual hybrid) - this
script adds the held-out linear trend prediction (fit on train only,
extrapolated to the test weeks) back to the booster's raw output before
computing any test-set metric, recovering the forecast in the original
scale.
"""

import argparse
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
import xgboost as xgb
from sagemaker.model_metrics import MetricsSource, ModelMetrics

REGION = "eu-west-2"


def load_config(path):
    with open(path) as f:
        return json.load(f)


def parse_s3_uri(uri):
    bucket, key = uri.replace("s3://", "").split("/", 1)
    return bucket, key


def rmse(y_true, y_pred):
    return math.sqrt(np.mean((np.asarray(y_true) - np.asarray(y_pred)) ** 2))


def mae(y_true, y_pred):
    return float(np.mean(np.abs(np.asarray(y_true) - np.asarray(y_pred))))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--tuning-job-name", required=True)
    parser.add_argument("--role-arn", required=True)
    parser.add_argument("--work-dir", default="work")
    args = parser.parse_args()

    config = load_config(args.config)
    track = config["track"]

    session = boto3.Session(profile_name="northwind", region_name=REGION)
    sm = session.client("sagemaker")
    s3 = session.client("s3")

    tuning_desc = sm.describe_hyper_parameter_tuning_job(HyperParameterTuningJobName=args.tuning_job_name)
    best = tuning_desc["BestTrainingJob"]
    best_job_name = best["TrainingJobName"]
    best_val_rmse = best["FinalHyperParameterTuningJobObjectiveMetric"]["Value"]
    print(f"[{track}] best training job: {best_job_name}, validation:rmse = {best_val_rmse}")

    job_desc = sm.describe_training_job(TrainingJobName=best_job_name)
    channels = [c["ChannelName"] for c in job_desc["InputDataConfig"]]
    assert "test" not in channels, f"test channel must never appear on a training job: {channels}"
    print(f"[{track}] confirmed training channels (no test leak): {channels}")

    model_s3_uri = job_desc["ModelArtifacts"]["S3ModelArtifacts"]
    bucket, key = parse_s3_uri(model_s3_uri)

    with tempfile.TemporaryDirectory() as tmp:
        tar_path = os.path.join(tmp, "model.tar.gz")
        s3.download_file(bucket, key, tar_path)
        with tarfile.open(tar_path) as tar:
            tar.extractall(tmp)
        model_files = [f for f in os.listdir(tmp) if "xgboost" in f.lower() or f.endswith(".model") or f.endswith(".bin")]
        model_file = model_files[0] if model_files else "xgboost-model"
        booster = xgb.Booster()
        booster.load_model(os.path.join(tmp, model_file))

    test_csv = os.path.join(args.work_dir, f"{track}_test.csv")
    test_df = pd.read_csv(test_csv, header=None)
    y_test = test_df.iloc[:, 0].values  # true (non-detrended) target - test.csv's contract is unchanged
    X_test = test_df.iloc[:, 1:].values

    dtest = xgb.DMatrix(X_test)
    residual_pred = booster.predict(dtest)  # XGBoost only ever sees/predicts the DETRENDED residual

    trend_path = os.path.join(args.work_dir, f"{track}_test_trend.csv")
    trend_pred = pd.read_csv(trend_path, header=None).iloc[:, 0].values
    assert len(trend_pred) == len(residual_pred), "trend/residual row count mismatch - split manifest out of sync"
    y_pred = residual_pred + trend_pred  # recover the forecast in the original scale
    print(f"[{track}] hybrid prediction = XGBoost residual + linear trend "
          f"(residual range [{residual_pred.min():.2f}, {residual_pred.max():.2f}], "
          f"trend range [{trend_pred.min():.2f}, {trend_pred.max():.2f}])")

    test_rmse = rmse(y_test, y_pred)
    test_mae = mae(y_test, y_pred)
    print(f"[{track}] TEST SET (evaluated once): rmse={test_rmse:.4f}, mae={test_mae:.4f}")

    # Baselines for comparison (also computed from train/manifest, printed
    # for the verification step - not gating registration here).
    with open(os.path.join(args.work_dir, f"{track}_split_manifest.json")) as f:
        manifest = json.load(f)
    train_csv = os.path.join(args.work_dir, f"{track}_train.csv")
    train_df = pd.read_csv(train_csv, header=None)
    y_train_mean = train_df.iloc[:, 0].mean()
    mean_baseline_rmse = rmse(y_test, np.full_like(y_test, y_train_mean, dtype=float))

    naive_col_idx = 1 + manifest["feature_columns_in_order"].index(config["naive_baseline_column"])
    naive_pred = test_df.iloc[:, naive_col_idx].values
    naive_rmse = rmse(y_test, naive_pred)
    print(f"[{track}] mean-baseline rmse={mean_baseline_rmse:.4f}, naive-persistence rmse={naive_rmse:.4f}")

    # Local backtest print: predicted vs actual per test row.
    print(f"[{track}] backtest (predicted vs actual):")
    for actual, pred in zip(y_test, y_pred):
        print(f"    actual={actual:.2f}  predicted={pred:.2f}  diff={pred - actual:+.2f}")

    metrics_payload = {
        "regression_metrics": {
            "rmse": {"value": test_rmse, "standard_deviation": "NaN"},
            "mae": {"value": test_mae, "standard_deviation": "NaN"},
        }
    }
    metrics_key = f"models/{track}/metrics/{best_job_name}-test-metrics.json"
    s3.put_object(
        Bucket="northwind-case-study-ml-ai-engineering",
        Key=metrics_key,
        Body=json.dumps(metrics_payload).encode("utf-8"),
        ContentType="application/json",
    )
    metrics_s3_uri = f"s3://northwind-case-study-ml-ai-engineering/{metrics_key}"

    image_uri_resp = job_desc["AlgorithmSpecification"]["TrainingImage"]

    model_package_input = {
        "ModelPackageGroupName": config["model_package_group_name"],
        "ModelPackageDescription": (
            f"{track} track (linear-trend + XGBoost-residual hybrid) - best job {best_job_name}, "
            f"test rmse={test_rmse:.4f}. NOTE: this Model Package's artifact alone predicts a DETRENDED "
            f"residual - the linear trend component (coefficients in {track}_split_manifest.json's "
            f"trend_model) must be added back at inference time; it is not embedded in this artifact."
        ),
        "InferenceSpecification": {
            "Containers": [{"Image": image_uri_resp, "ModelDataUrl": model_s3_uri}],
            "SupportedContentTypes": ["text/csv"],
            "SupportedResponseMIMETypes": ["text/csv"],
            "SupportedRealtimeInferenceInstanceTypes": ["ml.m5.large"],
            "SupportedTransformInstanceTypes": ["ml.m5.large"],
        },
        "ModelApprovalStatus": "PendingManualApproval",
        "ModelMetrics": {
            "ModelQuality": {
                "Statistics": {"ContentType": "application/json", "S3Uri": metrics_s3_uri}
            }
        },
        "CustomerMetadataProperties": {
            "track": track,
            "model_type": "linear_trend_plus_xgboost_residual_hybrid",
            "tuning_job_name": args.tuning_job_name,
            "best_training_job_name": best_job_name,
            "test_week_range": f"{manifest['splits']['test']['min_week']} to {manifest['splits']['test']['max_week']}",
            "validation_rmse_on_detrended_residual": str(best_val_rmse),
            "test_rmse_final_hybrid": str(test_rmse),
            # SageMaker's CustomerMetadataProperties values only permit
            # [letters/spaces/numbers/_.:/=+-@] - no brackets, commas, or
            # quotes (confirmed via a real ValidationException), so lists
            # are joined space-separated rather than using Python repr.
            "trend_coefficients": " ".join(f"{c:.4f}" for c in manifest["trend_model"]["coefficients"]),
            "trend_design_columns": " ".join(["intercept"] + manifest["trend_model"]["design_columns"]),
        },
    }

    response = sm.create_model_package(**model_package_input)
    print(f"[{track}] registered model package: {response['ModelPackageArn']} (PendingManualApproval)")

    with open(os.path.join(args.work_dir, f"{track}_model_package_arn.txt"), "w") as f:
        f.write(response["ModelPackageArn"])


if __name__ == "__main__":
    main()

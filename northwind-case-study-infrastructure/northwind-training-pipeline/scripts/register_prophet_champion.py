"""Registers the infra track's Prophet training job as a new Model Package
version in the existing Model Package Group, following
evaluate_and_register.py's exact pattern - triggered because compare_results.py
showed Prophet (native logistic growth, cap=98) beats BOTH the existing
XGBoost hybrid (rmse 8.32 vs 3.22) and the naive-persistence baseline
(rmse 4.05 vs 3.22) on the infra track, per the plan's evidence-based
registration rule.

Unlike the pooled XGBoost/LightGBM/sklearn artifacts, this one holds THREE
per-entity Prophet models (one per service) with no entity-routing
inference handler defined yet (train.py only implements the training entry
point) - real-time/batch serving needs Stage 4 work. Registered anyway,
with that limitation stated explicitly in both the description and
CustomerMetadataProperties, because create_model_package is a Model
Registry record of the champion decision, not a deployment step.
"""

import argparse
import json
import os

os.environ.setdefault("AWS_PROFILE", "northwind")

import boto3

REGION = "eu-west-2"


def load_config(path):
    with open(path) as f:
        return json.load(f)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--prophet-job-name", required=True)
    parser.add_argument("--work-dir", default="work")
    args = parser.parse_args()

    config = load_config(args.config)
    track = config["track"]

    session = boto3.Session(profile_name="northwind", region_name=REGION)
    sm = session.client("sagemaker")
    s3 = session.client("s3")

    job_desc = sm.describe_training_job(TrainingJobName=args.prophet_job_name)
    channels = [c["ChannelName"] for c in job_desc["InputDataConfig"]]
    assert "test" not in channels, f"test channel must never appear on a training job: {channels}"
    print(f"[{track}] confirmed training channels (no test leak): {channels}")

    model_s3_uri = job_desc["ModelArtifacts"]["S3ModelArtifacts"]
    image_uri = job_desc["AlgorithmSpecification"]["TrainingImage"]
    hyperparameters = job_desc["HyperParameters"]

    with open(os.path.join(args.work_dir, f"{track}_algorithm_comparison.json")) as f:
        comparison = json.load(f)
    prophet_result = comparison["results"]["prophet"]
    xgboost_result = comparison["results"]["xgboost"]
    naive_rmse = comparison["naive_baseline_rmse"]
    print(f"[{track}] Prophet test rmse={prophet_result['rmse']:.4f} vs "
          f"XGBoost hybrid rmse={xgboost_result['rmse']:.4f} vs naive baseline rmse={naive_rmse:.4f}")

    metrics_payload = {
        "regression_metrics": {
            "rmse": {"value": prophet_result["rmse"], "standard_deviation": "NaN"},
            "mae": {"value": prophet_result["mae"], "standard_deviation": "NaN"},
        }
    }
    metrics_key = f"models/{track}/metrics/{args.prophet_job_name}-test-metrics.json"
    s3.put_object(
        Bucket="northwind-case-study-ml-ai-engineering",
        Key=metrics_key,
        Body=json.dumps(metrics_payload).encode("utf-8"),
        ContentType="application/json",
    )
    metrics_s3_uri = f"s3://northwind-case-study-ml-ai-engineering/{metrics_key}"

    model_package_input = {
        "ModelPackageGroupName": config["model_package_group_name"],
        "ModelPackageDescription": (
            f"{track} track CHAMPION (per-entity Prophet, growth=logistic, cap=98) - "
            f"job {args.prophet_job_name}, test rmse={prophet_result['rmse']:.4f}, beats both the "
            f"prior XGBoost-hybrid champion (rmse={xgboost_result['rmse']:.4f}) and the naive-persistence "
            f"baseline (rmse={naive_rmse:.4f}). NOTE: this artifact bundles THREE independent per-entity "
            f"Prophet models (one per service) with no entity-routing inference handler implemented yet - "
            f"train.py only defines the training entry point, not model_fn/input_fn/predict_fn for serving. "
            f"Real-time or batch deployment requires that routing logic to be built (Stage 4 scope), not "
            f"present in this artifact as registered."
        ),
        "InferenceSpecification": {
            "Containers": [{"Image": image_uri, "ModelDataUrl": model_s3_uri}],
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
            "model_type": "prophet_per_entity_logistic_growth",
            "prophet_job_name": args.prophet_job_name,
            "growth_mode": hyperparameters.get("growth", "").strip('"'),
            "logistic_cap": hyperparameters.get("cap", ""),
            "test_rmse": str(prophet_result["rmse"]),
            "test_mae": str(prophet_result["mae"]),
            "prior_champion_xgboost_test_rmse": str(xgboost_result["rmse"]),
            "naive_baseline_test_rmse": str(naive_rmse),
            "inference_handler_status": "not_implemented_training_entry_point_only",
        },
    }

    response = sm.create_model_package(**model_package_input)
    print(f"[{track}] registered Prophet CHAMPION model package: {response['ModelPackageArn']} (PendingManualApproval)")

    with open(os.path.join(args.work_dir, f"{track}_prophet_model_package_arn.txt"), "w") as f:
        f.write(response["ModelPackageArn"])


if __name__ == "__main__":
    main()

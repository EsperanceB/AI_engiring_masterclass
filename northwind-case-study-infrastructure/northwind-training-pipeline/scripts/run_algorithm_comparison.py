"""Launches one SageMaker Script Mode training (or HPO tuning) job for a
given (track, algorithm-family) combination, using sagemaker.sklearn.SKLearn
as the common Framework Estimator for all 4 open-source families (none has
a dedicated SageMaker Framework Estimator).

LightGBM/sklearn: pooled, full 20-job Bayesian HyperparameterTuner (same
budget as the existing built-in-XGBoost tuning, for a fair comparison),
reusing the existing pooled train.csv/validation.csv unchanged.

Prophet/SARIMAX: per-entity, a single Estimator.fit() (no SageMaker tuner -
per-entity model selection happens INSIDE the script via a small internal
grid), pointed at the per-entity raw_series CSVs from
prepare_prophet_sarimax_data.py.
"""

import argparse
import json
import os
import sys

os.environ.setdefault("AWS_PROFILE", "northwind")
os.environ.setdefault("SAGEMAKER_SUPPRESS_V2_WARNING", "1")

# The Windows console's default cp1252 codec can't encode some characters
# SageMaker's log streaming prints from CloudWatch (seen mid-run: it crashed
# the driver process itself, after the AWS-side job had already been created
# and was running - the job then completes untracked by this script).
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import boto3
import sagemaker
from sagemaker.inputs import TrainingInput
from sagemaker.sklearn.estimator import SKLearn
from sagemaker.tuner import CategoricalParameter, ContinuousParameter, HyperparameterTuner, IntegerParameter

REGION = "eu-west-2"
FRAMEWORK_VERSION = "1.2-1"


def load_config(path):
    with open(path) as f:
        return json.load(f)


def make_session():
    boto_session = boto3.Session(profile_name="northwind", region_name=REGION)
    return sagemaker.Session(boto_session=boto_session)


def run_lightgbm(config, role_arn, session, max_jobs, max_parallel_jobs):
    track = config["track"]
    estimator = SKLearn(
        entry_point="train.py",
        source_dir="algorithms/lightgbm",
        role=role_arn,
        framework_version=FRAMEWORK_VERSION,
        instance_type="ml.m5.large",
        instance_count=1,
        sagemaker_session=session,
        # SKLearn's default source-code upload location is a SageMaker-
        # managed session bucket our least-privilege execution role has no
        # access to (confirmed via a real 403 Forbidden on the training
        # container's source download). Point it at our own bucket's
        # already-permitted training/* prefix instead.
        code_location=config["training_s3_prefix"].rstrip("/") + "/code",
        use_spot_instances=True,
        max_run=1800,
        max_wait=3600,
        output_path=config["model_artifacts_s3_prefix"].rstrip("/") + "/lightgbm/output/",
        metric_definitions=[{"Name": "validation:rmse", "Regex": r"validation:rmse[:=]\s*([0-9\.]+)"}],
    )
    hyperparameter_ranges = {
        "num-leaves": IntegerParameter(15, 127),
        "learning-rate": ContinuousParameter(0.01, 0.3),
        "n-estimators": IntegerParameter(50, 500),
        "min-child-samples": IntegerParameter(5, 50),
        "subsample": ContinuousParameter(0.5, 1.0),
    }
    tuner = HyperparameterTuner(
        estimator, objective_metric_name="validation:rmse", objective_type="Minimize",
        hyperparameter_ranges=hyperparameter_ranges, strategy="Bayesian",
        max_jobs=max_jobs, max_parallel_jobs=max_parallel_jobs,
        base_tuning_job_name=f"nw-{track}-lgbm",
        metric_definitions=[{"Name": "validation:rmse", "Regex": r"validation:rmse[:=]\s*([0-9\.]+)"}],
    )
    train_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/train/train.csv", content_type="text/csv")
    val_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/validation/validation.csv", content_type="text/csv")
    tuner.fit({"train": train_input, "validation": val_input}, wait=True)
    return {"type": "tuning_job", "name": tuner.latest_tuning_job.name}


def run_sklearn(config, role_arn, session, max_jobs, max_parallel_jobs):
    track = config["track"]
    estimator = SKLearn(
        entry_point="train.py",
        source_dir="algorithms/sklearn_models",
        role=role_arn,
        framework_version=FRAMEWORK_VERSION,
        instance_type="ml.m5.large",
        instance_count=1,
        sagemaker_session=session,
        # SKLearn's default source-code upload location is a SageMaker-
        # managed session bucket our least-privilege execution role has no
        # access to (confirmed via a real 403 Forbidden on the training
        # container's source download). Point it at our own bucket's
        # already-permitted training/* prefix instead.
        code_location=config["training_s3_prefix"].rstrip("/") + "/code",
        use_spot_instances=True,
        max_run=1800,
        max_wait=3600,
        output_path=config["model_artifacts_s3_prefix"].rstrip("/") + "/sklearn/output/",
        metric_definitions=[{"Name": "validation:rmse", "Regex": r"validation:rmse[:=]\s*([0-9\.]+)"}],
    )
    hyperparameter_ranges = {
        "model-type": CategoricalParameter(["random_forest", "gradient_boosting"]),
        "n-estimators": IntegerParameter(50, 500),
        "max-depth": IntegerParameter(2, 10),
        "learning-rate": ContinuousParameter(0.01, 0.3),
    }
    tuner = HyperparameterTuner(
        estimator, objective_metric_name="validation:rmse", objective_type="Minimize",
        hyperparameter_ranges=hyperparameter_ranges, strategy="Bayesian",
        max_jobs=max_jobs, max_parallel_jobs=max_parallel_jobs,
        base_tuning_job_name=f"nw-{track}-sklearn",
        metric_definitions=[{"Name": "validation:rmse", "Regex": r"validation:rmse[:=]\s*([0-9\.]+)"}],
    )
    train_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/train/train.csv", content_type="text/csv")
    val_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/validation/validation.csv", content_type="text/csv")
    tuner.fit({"train": train_input, "validation": val_input}, wait=True)
    return {"type": "tuning_job", "name": tuner.latest_tuning_job.name}


def run_prophet(config, role_arn, session, test_weeks, val_weeks):
    track = config["track"]
    hyperparameters = {"track": track, "growth": config["prophet_growth"], "test-weeks": test_weeks, "val-weeks": val_weeks}
    if config["prophet_growth"] == "logistic":
        hyperparameters["cap"] = config["prophet_logistic_cap"]

    estimator = SKLearn(
        entry_point="train.py",
        source_dir="algorithms/prophet",
        base_job_name=f"nw-{track}-prophet",
        role=role_arn,
        framework_version=FRAMEWORK_VERSION,
        instance_type="ml.m5.large",
        instance_count=1,
        sagemaker_session=session,
        # SKLearn's default source-code upload location is a SageMaker-
        # managed session bucket our least-privilege execution role has no
        # access to (confirmed via a real 403 Forbidden on the training
        # container's source download). Point it at our own bucket's
        # already-permitted training/* prefix instead.
        code_location=config["training_s3_prefix"].rstrip("/") + "/code",
        use_spot_instances=False,  # a Spot interruption mid-CmdStan-compile wastes the whole build
        max_run=3600,
        output_path=config["model_artifacts_s3_prefix"].rstrip("/") + "/prophet/output/",
        hyperparameters=hyperparameters,
    )
    train_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/raw_series/train/", content_type="text/csv")
    val_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/raw_series/validation/", content_type="text/csv")
    estimator.fit({"train": train_input, "validation": val_input}, wait=True)
    return {"type": "training_job", "name": estimator.latest_training_job.name}


def run_sarimax(config, role_arn, session, test_weeks, val_weeks):
    track = config["track"]
    estimator = SKLearn(
        entry_point="train.py",
        source_dir="algorithms/sarimax",
        base_job_name=f"nw-{track}-sarimax",
        role=role_arn,
        framework_version=FRAMEWORK_VERSION,
        instance_type="ml.m5.large",
        instance_count=1,
        sagemaker_session=session,
        # SKLearn's default source-code upload location is a SageMaker-
        # managed session bucket our least-privilege execution role has no
        # access to (confirmed via a real 403 Forbidden on the training
        # container's source download). Point it at our own bucket's
        # already-permitted training/* prefix instead.
        code_location=config["training_s3_prefix"].rstrip("/") + "/code",
        use_spot_instances=True,
        max_run=1800,
        max_wait=3600,
        output_path=config["model_artifacts_s3_prefix"].rstrip("/") + "/sarimax/output/",
        hyperparameters={"track": track, "test-weeks": test_weeks, "val-weeks": val_weeks},
    )
    train_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/raw_series/train/", content_type="text/csv")
    val_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/raw_series/validation/", content_type="text/csv")
    estimator.fit({"train": train_input, "validation": val_input}, wait=True)
    return {"type": "training_job", "name": estimator.latest_training_job.name}


FAMILY_RUNNERS = {
    "lightgbm": run_lightgbm,
    "sklearn": run_sklearn,
    "prophet": run_prophet,
    "sarimax": run_sarimax,
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--family", required=True, choices=list(FAMILY_RUNNERS))
    parser.add_argument("--role-arn", required=True)
    parser.add_argument("--max-jobs", type=int, default=20)
    parser.add_argument("--max-parallel-jobs", type=int, default=2)
    parser.add_argument("--test-weeks", type=int, default=8)
    parser.add_argument("--val-weeks", type=int, default=12)
    parser.add_argument("--work-dir", default="work")
    args = parser.parse_args()

    config = load_config(args.config)
    track = config["track"]
    session = make_session()

    if args.family in ("lightgbm", "sklearn"):
        result = FAMILY_RUNNERS[args.family](config, args.role_arn, session, args.max_jobs, args.max_parallel_jobs)
    else:
        result = FAMILY_RUNNERS[args.family](config, args.role_arn, session, args.test_weeks, args.val_weeks)

    print(f"[{track}/{args.family}] {result['type']} complete: {result['name']}")
    out_path = os.path.join(args.work_dir, f"{track}_{args.family}_job_name.txt")
    with open(out_path, "w") as f:
        json.dump(result, f)
    print(f"[{track}/{args.family}] wrote job reference -> {out_path}")


if __name__ == "__main__":
    main()

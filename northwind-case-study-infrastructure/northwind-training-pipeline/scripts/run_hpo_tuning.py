"""Launch a SageMaker Bayesian HPO tuning job for a track's built-in
XGBoost regression, tracked via SageMaker Experiments (native Run API,
no MLflow). Only train/validation channels are ever passed here - the
test set is never touched by tuning, only by evaluate_and_register.py.
"""

import argparse
import json
import os
import time

os.environ.setdefault("AWS_PROFILE", "northwind")
os.environ.setdefault("SAGEMAKER_SUPPRESS_V2_WARNING", "1")

import sagemaker
from sagemaker import image_uris
from sagemaker.estimator import Estimator
from sagemaker.experiments.run import Run
from sagemaker.inputs import TrainingInput
from sagemaker.tuner import ContinuousParameter, HyperparameterTuner, IntegerParameter

REGION = "eu-west-2"


def load_config(path):
    with open(path) as f:
        return json.load(f)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--role-arn", required=True)
    parser.add_argument("--max-jobs", type=int, default=20)
    parser.add_argument("--max-parallel-jobs", type=int, default=2)
    args = parser.parse_args()

    config = load_config(args.config)
    track = config["track"]

    boto_session = __import__("boto3").Session(profile_name="northwind", region_name=REGION)
    session = sagemaker.Session(boto_session=boto_session)

    image_uri = image_uris.retrieve("xgboost", region=REGION, version="1.7-1")
    print(f"[{track}] using image: {image_uri}")

    output_path = config["model_artifacts_s3_prefix"].rstrip("/") + "/output/"
    checkpoint_s3_uri = config["model_artifacts_s3_prefix"].rstrip("/") + "/checkpoints/"

    estimator = Estimator(
        image_uri=image_uri,
        role=args.role_arn,
        instance_count=1,
        instance_type="ml.m5.large",
        output_path=output_path,
        use_spot_instances=True,
        max_run=1800,
        max_wait=3600,
        checkpoint_s3_uri=checkpoint_s3_uri,
        sagemaker_session=session,
    )
    estimator.set_hyperparameters(
        objective="reg:squarederror",
        eval_metric="rmse",
        early_stopping_rounds=10,
        num_round=100,
    )

    hyperparameter_ranges = {
        "max_depth": IntegerParameter(3, 10),
        "eta": ContinuousParameter(0.01, 0.3),
        "num_round": IntegerParameter(50, 500),
        "min_child_weight": ContinuousParameter(1, 10),
        "subsample": ContinuousParameter(0.5, 1.0),
    }

    tuner = HyperparameterTuner(
        estimator,
        objective_metric_name="validation:rmse",
        objective_type="Minimize",
        hyperparameter_ranges=hyperparameter_ranges,
        strategy="Bayesian",
        max_jobs=args.max_jobs,
        max_parallel_jobs=args.max_parallel_jobs,
        base_tuning_job_name=f"northwind-{track}",
    )

    train_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/train/train.csv", content_type="text/csv")
    val_input = TrainingInput(config["training_s3_prefix"].rstrip("/") + "/validation/validation.csv", content_type="text/csv")

    run_name = f"hpo-{track}-{int(time.time())}"
    with Run(experiment_name=f"northwind-{track}-forecast", run_name=run_name, sagemaker_session=session):
        # test channel is deliberately NEVER passed to fit() - tuning must
        # never see the held-out test set.
        tuner.fit({"train": train_input, "validation": val_input}, wait=True)

    tuning_job_name = tuner.latest_tuning_job.name
    print(f"[{track}] tuning job complete: {tuning_job_name}")

    with open(f"work/{track}_tuning_job_name.txt", "w") as f:
        f.write(tuning_job_name)


if __name__ == "__main__":
    main()

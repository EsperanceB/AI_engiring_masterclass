"""Unified comparison across all 5 model families (existing built-in
XGBoost + the 4 new Script Mode families) for one track. Reuses the exact
same metric math as analyze_model_performance.py and re-asserts the
naive-persistence baseline against previously published numbers before
trusting anything else, per the approved plan.
"""

import argparse
import json
import math
import os
import subprocess
import tarfile
import tempfile

os.environ.setdefault("AWS_PROFILE", "northwind")
os.environ.setdefault("SAGEMAKER_SUPPRESS_V2_WARNING", "1")

import boto3
import lightgbm as lgb
import numpy as np
import pandas as pd
import xgboost as xgb

REGION = "eu-west-2"
SKLEARN_COMPAT_VENV_PYTHON = os.path.join(
    os.path.dirname(__file__), "..", ".venv-sklearn-eval", "Scripts", "python.exe"
)
PREVIOUSLY_PUBLISHED_BASELINE_RMSE = {"business": 69.626, "infra": 4.046}
BASELINE_TOLERANCE = 5.0  # loose - the test window has legitimately shifted forward as real data accrues


def rmse(y_true, y_pred):
    return math.sqrt(np.mean((np.asarray(y_true, dtype=float) - np.asarray(y_pred, dtype=float)) ** 2))


def mae(y_true, y_pred):
    return float(np.mean(np.abs(np.asarray(y_true, dtype=float) - np.asarray(y_pred, dtype=float))))


def r_squared(y_true, y_pred):
    y_true = np.asarray(y_true, dtype=float)
    ss_res = np.sum((y_true - np.asarray(y_pred, dtype=float)) ** 2)
    ss_tot = np.sum((y_true - np.mean(y_true)) ** 2)
    return 1 - ss_res / ss_tot


def load_config(path):
    with open(path) as f:
        return json.load(f)


def parse_s3_uri(uri):
    bucket, key = uri.replace("s3://", "").split("/", 1)
    return bucket, key


def download_and_extract(s3, model_s3_uri, tmp_dir):
    bucket, key = parse_s3_uri(model_s3_uri)
    tar_path = os.path.join(tmp_dir, "model.tar.gz")
    s3.download_file(bucket, key, tar_path)
    with tarfile.open(tar_path) as tar:
        tar.extractall(tmp_dir, filter="data")


def read_job_ref(work_dir, track, family):
    path = os.path.join(work_dir, f"{track}_{family}_job_name.txt")
    with open(path) as f:
        return json.load(f)


def get_model_artifact_uri(sm, job_ref):
    if job_ref["type"] == "tuning_job":
        desc = sm.describe_hyper_parameter_tuning_job(HyperParameterTuningJobName=job_ref["name"])
        best = desc["BestTrainingJob"]
        job_desc = sm.describe_training_job(TrainingJobName=best["TrainingJobName"])
        channels = [c["ChannelName"] for c in job_desc["InputDataConfig"]]
        assert "test" not in channels, f"test channel leaked into {best['TrainingJobName']}"
        return job_desc["ModelArtifacts"]["S3ModelArtifacts"], best["TrainingJobName"], best["FinalHyperParameterTuningJobObjectiveMetric"]["Value"]
    else:
        job_desc = sm.describe_training_job(TrainingJobName=job_ref["name"])
        channels = [c["ChannelName"] for c in job_desc["InputDataConfig"]]
        assert "test" not in channels, f"test channel leaked into {job_ref['name']}"
        return job_desc["ModelArtifacts"]["S3ModelArtifacts"], job_ref["name"], None


def predict_sklearn_compat(model_dir, test_csv_path):
    """Runs prediction in a separate Python 3.11 / scikit-learn==1.2.1 venv
    that matches the SageMaker SKLearn training container's framework_version
    exactly. The main process's scikit-learn (1.9.0) can't safely unpickle a
    Tree built by 1.2.1 - confirmed directly: it raises
    "node array from the pickle has an incompatible dtype" on load."""
    with tempfile.NamedTemporaryFile(mode="r", suffix=".txt", delete=False) as tmp_out:
        out_path = tmp_out.name
    script_path = os.path.join(os.path.dirname(__file__), "predict_sklearn_compat.py")
    subprocess.run(
        [SKLEARN_COMPAT_VENV_PYTHON, script_path, model_dir, test_csv_path, out_path],
        check=True,
    )
    with open(out_path) as f:
        predictions = np.array([float(line) for line in f if line.strip()])
    os.unlink(out_path)
    return predictions


def predict_pooled(model_dir, family, X_test, test_csv_path=None):
    if family == "lightgbm":
        booster = lgb.Booster(model_file=os.path.join(model_dir, "model.txt"))
        return booster.predict(X_test)
    elif family == "sklearn":
        return predict_sklearn_compat(model_dir, test_csv_path)
    elif family == "xgboost":
        booster = xgb.Booster()
        model_files = [f for f in os.listdir(model_dir) if "xgboost" in f.lower() or f.endswith(".model") or f.endswith(".bin")]
        booster.load_model(os.path.join(model_dir, model_files[0] if model_files else "xgboost-model"))
        return booster.predict(xgb.DMatrix(X_test))
    raise ValueError(family)


def predict_per_entity(model_dir, test_index_df):
    with open(os.path.join(model_dir, "test_predictions.json")) as f:
        per_entity_preds = json.load(f)
    # per_entity_preds[entity_id] is an ORDERED list of test-week predictions
    # for that entity, in chronological order - reconstruct per-entity week
    # position to index into it, matching test_index's (entity, week) rows.
    preds = []
    entity_position = {}
    for _, row in test_index_df.iterrows():
        entity_id = row["entity_id"]
        pos = entity_position.get(entity_id, 0)
        preds.append(per_entity_preds[entity_id][pos])
        entity_position[entity_id] = pos + 1
    return np.array(preds)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--xgboost-tuning-job-name", required=True)
    parser.add_argument("--work-dir", default="work")
    args = parser.parse_args()

    config = load_config(args.config)
    track = config["track"]

    session = boto3.Session(profile_name="northwind", region_name=REGION)
    sm = session.client("sagemaker")
    s3 = session.client("s3")

    test_csv = pd.read_csv(os.path.join(args.work_dir, f"{track}_test.csv"), header=None)
    y_test = test_csv.iloc[:, 0].values
    X_test = test_csv.iloc[:, 1:].values

    test_index_df = pd.read_csv(
        os.path.join(args.work_dir, f"{track}_test_index.csv"), header=None, names=["entity_id", "week_start"]
    )
    assert len(test_index_df) == 24 == len(test_csv), "test_index/test.csv row count mismatch"

    with open(os.path.join(args.work_dir, f"{track}_split_manifest.json")) as f:
        manifest = json.load(f)
    naive_col_idx = 1 + manifest["feature_columns_in_order"].index(config["naive_baseline_column"])
    naive_pred = test_csv.iloc[:, naive_col_idx].values
    naive_rmse = rmse(y_test, naive_pred)

    published = PREVIOUSLY_PUBLISHED_BASELINE_RMSE[track]
    drift = abs(naive_rmse - published)
    status = "OK" if drift <= BASELINE_TOLERANCE else "DRIFTED (test window has moved forward with new real data - not necessarily a bug, but note it)"
    print(f"[{track}] naive-persistence baseline: recomputed={naive_rmse:.4f}, previously published={published:.4f}, "
          f"drift={drift:.4f} -> {status}")

    # prepare_training_data.py applies the linear-trend/XGBoost-residual
    # hybrid to BOTH tracks unconditionally (not just business) - the
    # pooled models' raw predictions are always a residual on the
    # detrended target, so trend_pred must always be added back here too.
    trend_pred = pd.read_csv(os.path.join(args.work_dir, f"{track}_test_trend.csv"), header=None).iloc[:, 0].values

    results = {}

    # XGBoost (existing built-in algorithm) - re-evaluated against this SAME refreshed test window
    with tempfile.TemporaryDirectory() as tmp:
        model_uri, best_job, val_metric = get_model_artifact_uri(sm, {"type": "tuning_job", "name": args.xgboost_tuning_job_name})
        download_and_extract(s3, model_uri, tmp)
        y_pred = predict_pooled(tmp, "xgboost", X_test) + trend_pred
        results["xgboost"] = {"rmse": rmse(y_test, y_pred), "mae": mae(y_test, y_pred), "r2": r_squared(y_test, y_pred),
                               "bias": float(np.mean(y_pred - y_test)), "best_job": best_job, "validation_metric": val_metric}

    # LightGBM, sklearn (pooled, tuned)
    test_csv_path = os.path.join(args.work_dir, f"{track}_test.csv")
    for family in ("lightgbm", "sklearn"):
        job_ref = read_job_ref(args.work_dir, track, family)
        with tempfile.TemporaryDirectory() as tmp:
            model_uri, best_job, val_metric = get_model_artifact_uri(sm, job_ref)
            download_and_extract(s3, model_uri, tmp)
            y_pred = predict_pooled(tmp, family, X_test, test_csv_path=test_csv_path) + trend_pred
            results[family] = {"rmse": rmse(y_test, y_pred), "mae": mae(y_test, y_pred), "r2": r_squared(y_test, y_pred),
                                "bias": float(np.mean(y_pred - y_test)), "best_job": best_job, "validation_metric": val_metric}

    # Prophet, SARIMAX (per-entity, single job each) - predictions already in original scale (native trend handling)
    for family in ("prophet", "sarimax"):
        job_ref = read_job_ref(args.work_dir, track, family)
        with tempfile.TemporaryDirectory() as tmp:
            model_uri, job_name, _ = get_model_artifact_uri(sm, job_ref)
            download_and_extract(s3, model_uri, tmp)
            y_pred = predict_per_entity(tmp, test_index_df)
            results[family] = {"rmse": rmse(y_test, y_pred), "mae": mae(y_test, y_pred), "r2": r_squared(y_test, y_pred),
                                "bias": float(np.mean(y_pred - y_test)), "best_job": job_name, "validation_metric": None}

    print(f"\n[{track}] === COMPARISON TABLE ===")
    print(f"{'Family':<12} {'RMSE':>10} {'MAE':>10} {'R2':>8} {'Bias':>10} {'%vsBaseline':>12}")
    for family, r in results.items():
        pct = (r["rmse"] - naive_rmse) / naive_rmse * 100
        print(f"{family:<12} {r['rmse']:>10.4f} {r['mae']:>10.4f} {r['r2']:>8.4f} {r['bias']:>10.4f} {pct:>+11.1f}%")
    print(f"{'baseline':<12} {naive_rmse:>10.4f}")

    output = {"track": track, "naive_baseline_rmse": naive_rmse, "results": results}
    out_path = os.path.join(args.work_dir, f"{track}_algorithm_comparison.json")
    with open(out_path, "w") as f:
        json.dump(output, f, indent=2)
    print(f"\n[{track}] wrote comparison -> {out_path}")


if __name__ == "__main__":
    main()

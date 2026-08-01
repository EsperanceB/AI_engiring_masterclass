"""LightGBM training entry point (SageMaker Script Mode, SKLearn container).

Pooled across entities, reusing the EXACT SAME train.csv/validation.csv
already exported by prepare_training_data.py (target column 0, no header,
one-hot entity dummies among the feature columns) - same target-transform
per track already proven best (detrended residual for business,
compared/added back to the linear trend at evaluation time outside this
script; raw target for infra) - this makes LightGBM a genuine "same
methodology, different GBM implementation" comparison against the existing
built-in-XGBoost result, not a re-derivation from scratch.

Prints a `validation:rmse: <value>` line so the SageMaker HyperparameterTuner
(configured with a matching metric_definitions regex) can parse the
objective - the built-in XGBoost image does this natively, but a custom
Script Mode entry point must do it explicitly.
"""

import argparse
import os

import lightgbm as lgb
import numpy as np
import pandas as pd


def load_csv(path):
    df = pd.read_csv(path, header=None)
    y = df.iloc[:, 0].values
    X = df.iloc[:, 1:].values
    return X, y


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--num-leaves", type=int, default=31)
    parser.add_argument("--learning-rate", type=float, default=0.05)
    parser.add_argument("--n-estimators", type=int, default=200)
    parser.add_argument("--min-child-samples", type=int, default=10)
    parser.add_argument("--subsample", type=float, default=0.8)
    args = parser.parse_args()

    train_dir = os.environ["SM_CHANNEL_TRAIN"]
    val_dir = os.environ["SM_CHANNEL_VALIDATION"]
    model_dir = os.environ["SM_MODEL_DIR"]

    train_csv = [f for f in os.listdir(train_dir) if f.endswith(".csv")][0]
    val_csv = [f for f in os.listdir(val_dir) if f.endswith(".csv")][0]

    X_train, y_train = load_csv(os.path.join(train_dir, train_csv))
    X_val, y_val = load_csv(os.path.join(val_dir, val_csv))

    model = lgb.LGBMRegressor(
        num_leaves=args.num_leaves,
        learning_rate=args.learning_rate,
        n_estimators=args.n_estimators,
        min_child_samples=args.min_child_samples,
        subsample=args.subsample,
        subsample_freq=1,
        objective="regression",
        verbosity=-1,
    )
    model.fit(X_train, y_train)

    val_pred = model.predict(X_val)
    val_rmse = float(np.sqrt(np.mean((val_pred - y_val) ** 2)))
    # Parsed by the HyperparameterTuner's metric_definitions regex - do not
    # reformat this line without updating run_algorithm_comparison.py to match.
    print(f"validation:rmse: {val_rmse:.6f}")

    model.booster_.save_model(os.path.join(model_dir, "model.txt"))


if __name__ == "__main__":
    main()

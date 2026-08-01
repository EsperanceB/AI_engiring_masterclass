"""scikit-learn RandomForest/GradientBoosting training entry point
(SageMaker Script Mode, SKLearn container).

One shared script for both estimator types (--model-type), with model_type
itself included as a CategoricalParameter in the HyperparameterTuner's
search space alongside n_estimators/max_depth/learning_rate - the tuner
picks the best model type AND hyperparameters together, keeping this at one
job-per-track rather than doubling to two. Same pooled train.csv/
validation.csv and same per-track target-transform convention as LightGBM.
"""

import argparse
import os

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor, RandomForestRegressor


def load_csv(path):
    df = pd.read_csv(path, header=None)
    y = df.iloc[:, 0].values
    X = df.iloc[:, 1:].values
    return X, y


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-type", required=True, choices=["random_forest", "gradient_boosting"])
    parser.add_argument("--n-estimators", type=int, default=200)
    parser.add_argument("--max-depth", type=int, default=5)
    parser.add_argument("--learning-rate", type=float, default=0.05)  # gradient_boosting only
    args = parser.parse_args()

    train_dir = os.environ["SM_CHANNEL_TRAIN"]
    val_dir = os.environ["SM_CHANNEL_VALIDATION"]
    model_dir = os.environ["SM_MODEL_DIR"]

    train_csv = [f for f in os.listdir(train_dir) if f.endswith(".csv")][0]
    val_csv = [f for f in os.listdir(val_dir) if f.endswith(".csv")][0]

    X_train, y_train = load_csv(os.path.join(train_dir, train_csv))
    X_val, y_val = load_csv(os.path.join(val_dir, val_csv))

    if args.model_type == "random_forest":
        model = RandomForestRegressor(
            n_estimators=args.n_estimators,
            max_depth=args.max_depth,
            random_state=42,
        )
    else:
        model = GradientBoostingRegressor(
            n_estimators=args.n_estimators,
            max_depth=args.max_depth,
            learning_rate=args.learning_rate,
            random_state=42,
        )
    model.fit(X_train, y_train)

    val_pred = model.predict(X_val)
    val_rmse = float(np.sqrt(np.mean((val_pred - y_val) ** 2)))
    print(f"validation:rmse: {val_rmse:.6f}")
    print(f"chosen_model_type: {args.model_type}")

    joblib.dump(model, os.path.join(model_dir, "model.joblib"))
    with open(os.path.join(model_dir, "model_type.txt"), "w") as f:
        f.write(args.model_type)


if __name__ == "__main__":
    main()

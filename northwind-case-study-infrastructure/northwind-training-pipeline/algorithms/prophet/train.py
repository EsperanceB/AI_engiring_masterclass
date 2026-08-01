"""Prophet training entry point (SageMaker Script Mode, SKLearn container).

Per-entity univariate models (Prophet fits one series at a time - never
pooled). Growth mode is passed in as a hyperparameter and matched to each
track's known data-generating shape: 'linear' for the business track's
genuinely unbounded growth, 'logistic' (with an explicit cap) for the
infra track's genuinely saturating utilization curve - this is the one
algorithm in the whole comparison whose native model shape matches the
data-generating process, rather than a bolt-on fix.

No extra regressors (pure ds/y[+cap]) - deliberately, to keep this a clean
test of "does the native growth-mode shape alone help," not muddied by
extra features, and to avoid over-parameterizing an already-small
(~86-90 week) per-entity series.
"""

import argparse
import json
import os

import numpy as np
import pandas as pd

print("Installing/verifying cmdstan (Prophet's Stan backend) explicitly, "
      "rather than letting the first .fit() call trigger it silently...")
import cmdstanpy

try:
    cmdstanpy.install_cmdstan()
except Exception as e:
    print(f"cmdstanpy.install_cmdstan() raised (may already be installed): {e}")

from prophet import Prophet  # noqa: E402  (import after cmdstan install attempt)
from prophet.serialize import model_to_json  # noqa: E402

CHANGEPOINT_PRIOR_CANDIDATES = [0.01, 0.05, 0.5]


def fit_and_forecast(train_df, growth, cap, changepoint_prior_scale, periods):
    cols = ["ds", "y"] + (["cap"] if growth == "logistic" else [])
    fit_df = train_df[cols].copy()

    model = Prophet(
        growth=growth,
        changepoint_prior_scale=changepoint_prior_scale,
        weekly_seasonality=False,
        daily_seasonality=False,
        yearly_seasonality=False,
    )
    model.fit(fit_df)

    future = model.make_future_dataframe(periods=periods, freq="7D")
    if growth == "logistic":
        future["cap"] = cap
    forecast = model.predict(future)
    return model, forecast


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--track", required=True)
    parser.add_argument("--growth", required=True, choices=["linear", "logistic"])
    parser.add_argument("--cap", type=float, default=None)
    parser.add_argument("--test-weeks", type=int, default=8)
    parser.add_argument("--val-weeks", type=int, default=12)
    args = parser.parse_args()

    if args.growth == "logistic" and args.cap is None:
        raise ValueError("--cap is required when --growth logistic")

    train_dir = os.environ["SM_CHANNEL_TRAIN"]
    val_dir = os.environ["SM_CHANNEL_VALIDATION"]
    model_dir = os.environ["SM_MODEL_DIR"]
    output_dir = os.environ.get("SM_OUTPUT_DATA_DIR", ".")
    os.makedirs(output_dir, exist_ok=True)

    total_periods = args.val_weeks + args.test_weeks
    chosen = {}
    all_test_predictions = {}

    entity_files = sorted(f for f in os.listdir(train_dir) if f.endswith(".csv"))
    print(f"[{args.track}] found {len(entity_files)} entity series: {entity_files}")

    for fname in entity_files:
        entity_id = fname[:-4]
        train_df = pd.read_csv(os.path.join(train_dir, fname), parse_dates=["ds"])
        val_df = pd.read_csv(os.path.join(val_dir, fname), parse_dates=["ds"])
        if args.growth == "logistic":
            train_df["cap"] = args.cap

        best = None
        for cps in CHANGEPOINT_PRIOR_CANDIDATES:
            model, forecast = fit_and_forecast(train_df, args.growth, args.cap, cps, total_periods)
            val_pred = forecast.tail(total_periods).head(args.val_weeks)["yhat"].values
            val_rmse = float(np.sqrt(np.mean((val_pred - val_df["y"].values) ** 2)))
            print(f"[{args.track}] {entity_id} changepoint_prior_scale={cps} -> validation RMSE={val_rmse:.4f}")
            if best is None or val_rmse < best["val_rmse"]:
                best = {
                    "val_rmse": val_rmse,
                    "changepoint_prior_scale": cps,
                    "model": model,
                    "forecast": forecast,
                }

        test_pred = best["forecast"].tail(args.test_weeks)["yhat"].values
        all_test_predictions[entity_id] = test_pred.tolist()
        chosen[entity_id] = {
            "changepoint_prior_scale": best["changepoint_prior_scale"],
            "validation_rmse": best["val_rmse"],
        }
        print(f"[{args.track}] {entity_id}: chosen changepoint_prior_scale="
              f"{best['changepoint_prior_scale']} (validation RMSE={best['val_rmse']:.4f})")

        with open(os.path.join(model_dir, f"{entity_id}.json"), "w") as f:
            f.write(model_to_json(best["model"]))

    with open(os.path.join(model_dir, "test_predictions.json"), "w") as f:
        json.dump(all_test_predictions, f)
    with open(os.path.join(output_dir, "chosen_hyperparameters.json"), "w") as f:
        json.dump(chosen, f, indent=2)
    # SageMaker's own HyperParameters view can't see per-entity choices made
    # inside this script - this file (bundled into model.tar.gz too, for
    # convenience) is the independently-inspectable record of what was
    # actually selected per entity.
    with open(os.path.join(model_dir, "chosen_hyperparameters.json"), "w") as f:
        json.dump(chosen, f, indent=2)

    print(f"[{args.track}] done. Test predictions and chosen hyperparameters written.")


if __name__ == "__main__":
    main()

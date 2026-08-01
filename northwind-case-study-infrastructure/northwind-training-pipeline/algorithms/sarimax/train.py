"""statsmodels SARIMAX training entry point (SageMaker Script Mode, SKLearn
container).

Per-entity (never pooled). SARIMAX(order, trend='t') combines a
deterministic linear-in-time regressor (same "line that can extrapolate"
mechanism as the existing OLS trend hybrid) with an ARMA structure for
whatever autocorrelation remains - in one model class, satisfying "SARIMA +
linear trend regression" together rather than as two separate models.

No seasonal term: a period-52 seasonal component needs >= 2 full annual
cycles to estimate reliably, and this dataset has under 2 years of training
history. A small, reasoned (not exhaustive/auto_arima) candidate grid is
tried per entity and selected by validation RMSE - deliberately including
trend='c' (no forced linear extrapolation) as a safety valve for the infra
track, since SARIMAX has no logistic-growth equivalent to Prophet's and a
forced linear trend on a saturating series would likely replicate a milder
version of the same overshoot documented for the XGBoost hybrid.
"""

import argparse
import json
import os

import numpy as np
import pandas as pd
from statsmodels.tsa.statespace.sarimax import SARIMAX

CANDIDATES = [
    ((1, 1, 1), "t"), ((1, 1, 1), "c"),
    ((2, 1, 0), "t"), ((2, 1, 0), "c"),
    ((0, 1, 1), "t"), ((0, 1, 1), "c"),
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--track", required=True)
    parser.add_argument("--test-weeks", type=int, default=8)
    parser.add_argument("--val-weeks", type=int, default=12)
    args = parser.parse_args()

    train_dir = os.environ["SM_CHANNEL_TRAIN"]
    val_dir = os.environ["SM_CHANNEL_VALIDATION"]
    model_dir = os.environ["SM_MODEL_DIR"]
    output_dir = os.environ.get("SM_OUTPUT_DATA_DIR", ".")
    os.makedirs(output_dir, exist_ok=True)

    chosen = {}
    all_test_predictions = {}

    entity_files = sorted(f for f in os.listdir(train_dir) if f.endswith(".csv"))
    print(f"[{args.track}] found {len(entity_files)} entity series: {entity_files}")

    for fname in entity_files:
        entity_id = fname[:-4]
        train_df = pd.read_csv(os.path.join(train_dir, fname), parse_dates=["ds"])
        val_df = pd.read_csv(os.path.join(val_dir, fname), parse_dates=["ds"])
        train_y = train_df["y"].values
        val_y = val_df["y"].values

        best = None
        for order, trend in CANDIDATES:
            try:
                model = SARIMAX(
                    train_y, order=order, trend=trend,
                    enforce_stationarity=False, enforce_invertibility=False,
                )
                fitted = model.fit(disp=False)
                val_forecast = fitted.get_forecast(steps=args.val_weeks).predicted_mean
                val_rmse = float(np.sqrt(np.mean((np.asarray(val_forecast) - val_y) ** 2)))
            except Exception as e:
                print(f"[{args.track}] {entity_id} order={order} trend={trend} FAILED: {e}")
                continue
            print(f"[{args.track}] {entity_id} order={order} trend={trend} -> validation RMSE={val_rmse:.4f}")
            if best is None or val_rmse < best["val_rmse"]:
                best = {"val_rmse": val_rmse, "order": order, "trend": trend, "fitted": fitted}

        if best is None:
            raise RuntimeError(f"All SARIMAX candidates failed for entity {entity_id}")

        # Advance the winning model's internal (Kalman filter) state through
        # the REAL validation observations - refit=False guarantees no
        # coefficient is re-estimated, this is legitimate use of
        # already-known data, not leakage - then forecast the actual test
        # horizon from that updated state.
        extended = best["fitted"].append(val_y, refit=False)
        test_forecast = extended.get_forecast(steps=args.test_weeks).predicted_mean
        all_test_predictions[entity_id] = [float(v) for v in test_forecast]

        chosen[entity_id] = {
            "order": list(best["order"]), "trend": best["trend"], "validation_rmse": best["val_rmse"],
        }
        print(f"[{args.track}] {entity_id}: chosen order={best['order']} trend={best['trend']} "
              f"(validation RMSE={best['val_rmse']:.4f})")

        extended.save(os.path.join(model_dir, f"{entity_id}.pickle"))

    with open(os.path.join(model_dir, "test_predictions.json"), "w") as f:
        json.dump(all_test_predictions, f)
    with open(os.path.join(output_dir, "chosen_hyperparameters.json"), "w") as f:
        json.dump(chosen, f, indent=2)
    with open(os.path.join(model_dir, "chosen_hyperparameters.json"), "w") as f:
        json.dump(chosen, f, indent=2)

    print(f"[{args.track}] done.")


if __name__ == "__main__":
    main()

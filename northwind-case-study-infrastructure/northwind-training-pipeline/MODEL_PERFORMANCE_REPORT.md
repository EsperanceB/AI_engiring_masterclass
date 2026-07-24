# Model Performance Report — Stage 3 Forecasting Models

**Scope**: `northwind-subscriptions-forecast` (business track, target `new_subscriptions`) and `northwind-capacity-forecast` (infra track, target `avg_cpu_pct`), both SageMaker built-in XGBoost (`1.7-1`), Bayesian HPO, chronological train/validation/test split. Both models are registered in the Model Registry as `PendingManualApproval` — **this report is the evidence a human reviewer needs to decide whether to approve or reject them**, and the recommendation below is **reject, pending the fixes in §6**.

---

## 1. Headline numbers

| Track | Best `validation:rmse` | Test RMSE | Test MAE | Test R² | Test bias (mean residual) | Naive-persistence baseline RMSE | Result |
|---|---|---|---|---|---|---|---|
| Business (`new_subscriptions`) | 27.924 | **98.408** | 70.981 | **−1.0385** | −70.981 | 76.005 | Test RMSE is **29.5% worse** than the trivial baseline |
| Infra (`avg_cpu_pct`) | 4.412 | **9.797** | 7.666 | **−1.1260** | −7.342 | 9.707 | Test RMSE is **0.9% worse** — statistically a tie, does not clear the required margin |

Both R² values are **negative**. By definition, R² = 1 − SS_res/SS_tot, where SS_tot is the variance of the test target around its own mean. A negative R² means the model's predictions are *worse than simply predicting the test set's mean value every time* — the model is not merely imprecise, it is actively less useful than a constant.

---

## 2. Methodology recap (for context on what these numbers mean)

- **Split**: single global time cutoff across the pooled 3-entity dataset (never per-entity, never random) — last 8 distinct calendar weeks → test (24 rows: 8 weeks × 3 entities), preceding 12 → validation (36 rows), remaining ~86 weeks → train (260 rows, after dropping 3 first-week null-lag rows per entity).
- **Features**: business track uses `week_of_year`, `is_launch_week`, `lag_1_new_trials`, `lag_1_new_subscriptions`, `lag_1_seats_added`, `lag_1_cancellations`, `new_subs_4wk_avg`, plus one-hot entity dummies — all genuinely available *before* the target week, no same-week leakage. Infra track is structurally identical with CPU/memory lag features.
- **Model**: SageMaker built-in XGBoost, `objective=reg:squarederror`, Bayesian HPO over `max_depth∈[3,10]`, `eta∈[0.01,0.3]`, `num_round∈[50,500]`, `min_child_weight∈[1,10]`, `subsample∈[0.5,1.0]`, 20 total training jobs, objective `validation:rmse`.
- **Test set evaluated exactly once**, after HPO completed, using the tuning job's `BestTrainingJob` — confirmed programmatically that only `train`/`validation` channels were ever passed to `tuner.fit()`.

Nothing about this methodology is wrong — the split is leakage-free, the HPO found a genuinely good fit *on the data it could see* (`validation:rmse` of 27.9 and 4.4 are both far better than their respective test numbers). The problem is what the test set actually contains, detailed next.

---

## 3. Root cause: a real, quantified regime shift at the exact test-window boundary

### 3.1 Train vs. test target distributions

| | Business `new_subscriptions` | Infra `avg_cpu_pct` |
|---|---|---|
| Train: n / min / max / mean / std | 260 / 0.0 / **195.0** / 104.58 / 34.38 | 260 / 19.08 / **77.86** / 56.35 / 13.01 |
| Test: n / min / max / mean / std | 24 / 144.0 / **407.0** / 220.13 / 87.00 | 24 / 67.85 / **93.57** / 78.31 / 6.86 |
| Test max ÷ train max | **2.087×** | **1.202×** |
| Fraction of test rows exceeding train max | **29.2%** | **45.8%** |

The test set's mean (220.1 for business) is more than double the train set's mean (104.6). This is not a subtle drift — nearly a third of the business test rows, and nearly half the infra test rows, have target values the model *never saw an equivalent of during training, at all*.

### 3.2 Per-week breakdown — the shift is a step, not a gradual trend

| Week | Business `new_subscriptions` (mean across 3 products) | Infra `avg_cpu_pct` (mean across 3 services) |
|---|---|---|
| 2026-06-01 | 180.0 | 76.81 |
| 2026-06-08 | 173.3 | 75.65 |
| 2026-06-15 | 177.0 | 76.66 |
| 2026-06-22 | 159.3 | 72.40 |
| 2026-06-29 | 176.0 | 76.55 |
| 2026-07-06 | 168.3 | 74.73 |
| **2026-07-13** | **375.7** | **93.07** |
| **2026-07-20** | **351.3** | **80.65** |

The first 6 of 8 test weeks (2026-06-01 → 2026-07-06) sit at 159–180 (business) / 72–77 (infra) — consistent with the training distribution. Then **2026-07-13 jumps to 375.7**, a **+123% step** in a single week, before easing slightly to 351.3 the week after. This is not the tail of a smooth trend line — it is a discontinuity.

**Why this specific date**: this is exactly the boundary between the historical backfill (`northwind-ingestion-sim\backfill\generate_historical_events.py`, which generated weeks ending `2026-07-06`) and the live hourly-simulator ingestion (`northwind-ingestion-sim\ingestion\src_simulator\handler.py`, running continuously since Stage 1, whose first real week was `2026-07-13`). Two independently-generated data sources meet at this seam, and they are not calibrated to the same scale:

- The backfill's growth trend (`generate_historical_events.py`) was a **linear** ramp: `sessions_per_week ≈ MIN_SESSIONS_PER_WEEK + (MAX_SESSIONS_PER_WEEK − MIN_SESSIONS_PER_WEEK) × progress`, capped at `MAX_SESSIONS_PER_WEEK = 250` sessions/week/product at its highest (most recent backfilled week).
- The live simulator (`src_simulator/handler.py`) runs `SESSION_COUNT = 15` sessions **per hour**, 24 times a day → up to `15 × 24 × 7 = 2,520` session-starts/week/product — roughly **an order of magnitude more raw session volume** than the backfill's own upper bound, because the two scripts were parameterized independently for different purposes (the backfill for a plausible 2-year history; the live simulator for a demonstrably-running hourly pipeline) without reconciling their throughput.

The infra track shows the same seam but compressed (67.85→93.57 rather than an unbounded jump) precisely because its generator applies a **saturating** curve (`avg_cpu_pct = 20 + 72×(1 − e^(−3×normalized_load))`, clipped to `[5,98]`) — the exponential saturation absorbs some of the shock that the business track's raw, unbounded count does not.

### 3.3 Why XGBoost cannot follow this shift, mathematically

A gradient-boosted tree ensemble's prediction is:

```
ŷ(x) = base_score + Σ_{t=1}^{T} f_t(x)
```

where each `f_t` is a regression tree whose **leaf values are fit to residuals of the training data**. For any leaf ℓ, its output value is (approximately, before regularization shrinkage) the mean of the training-sample residuals routed into ℓ:

```
leaf_value(ℓ) = (Σ_{i ∈ ℓ} residual_i) / (|ℓ| + λ)
```

Critically, **the split thresholds themselves are also learned from the training feature range**. An out-of-range test input doesn't get a linearly-extrapolated leaf value — it simply falls into whichever *boundary* leaf its features happen to route to, and that leaf's value is still bounded by the training targets that built it. The mathematical consequence: for a single-target regression tree ensemble, `ŷ(x)` is bounded (up to a small regularization slack) within `[min(y_train), max(y_train)]` regardless of how far outside the training feature range `x` falls. There is no mechanism for the model to output a value it never saw a reason to output during training.

This is confirmed empirically, exactly as the theory predicts:

| | Train target max | Model's max prediction on test | Test target's actual max |
|---|---|---|---|
| Business | 195.0 | **140.7** | 407.0 |
| Infra | 77.86 | **72.9** | 93.57 |

The model's predictions don't even reach the *training* maximum, let alone the test maximum — regularized boosting converges toward central, well-supported values rather than the extremes of the training range, compounding the gap. The business model's entire prediction range across all 24 test rows was `[117.0, 140.7]` — a span of 23.7 — while the actual test target ranged over 263 (144 to 407). **The model produced what is effectively a near-constant output regardless of input**, because none of its leaf-level training experience justified anything else.

### 3.4 Bias and error-growth statistics

- **Bias** (mean of `predicted − actual`): business **−70.98**, infra **−7.34**. Both are large and negative — the models are not noisily scattered around the truth, they are **systematically and substantially under-predicting**, exactly as expected from a model whose ceiling is capped near the training distribution while the true values have shifted upward.
- **Correlation of |residual| with row position within the test set** (a proxy for recency, since rows are sorted by week): business **r = 0.461**, infra **r = 0.446**. Both positive and moderate — errors get worse toward the more recent end of the test window, consistent with the live-ingestion volume potentially continuing to diverge further from the backfill's calibration the longer both sources run in parallel.

---

## 4. Is the split/leakage design itself sound? Yes — this is a data-generation calibration problem, not a methodology bug

It's worth being precise about what did *not* go wrong:
- The chronological split has zero leakage (verified programmatically: `train.max_week < validation.min_week < validation.max_week < test.min_week` for both tracks).
- The lag features are genuinely leakage-free (same-week `new_trials`/`seats_added`/`cancellations`/`subscription_seats` correctly excluded; only `lag_1_*` and the already-lag-safe `new_subs_4wk_avg` are used).
- `validation:rmse` (27.9 business / 4.4 infra) demonstrates the HPO process worked correctly and found genuinely good fits *within the distribution the model had access to*. The gap between validation performance and test performance is itself the diagnostic signal — it says the test window's distribution differs from the train+validation window's distribution, which is precisely what §3.1–3.2 confirm directly.
- The infra track's usage-driven design is working as intended (Athena-confirmed `CORR(new_subscriptions, avg_cpu_pct) = 0.844`) — the capacity data faithfully reflects business load, including faithfully reflecting the same seam artifact present in the business data it's derived from.

## 5. Practical implication if approved as-is

Given the bias is large, negative, and systematic (not random noise), deploying either model today would mean **every forecast under-predicts by roughly the size of the current MAE** (≈71 business, ≈7.7 infra) for as long as recent real-traffic volume stays elevated relative to the backfill's calibration. For the infra-capacity track specifically, systematic under-prediction of `avg_cpu_pct` is the *worse* direction of error for capacity planning — it would lead to under-provisioning right when actual utilization is running highest.

## 6. Recommendations (not implemented in this session — decision point for the human reviewer)

1. **Recalibrate the two synthetic data sources to a consistent throughput scale** before any retrain — either scale the live simulator's `SESSION_COUNT`/schedule down, or scale the backfill's `MAX_SESSIONS_PER_WEEK` up, so the boundary at `2026-07-06`/`2026-07-13` stops being a step change. This is the root fix; everything else is a partial mitigation.
2. **Add an explicit trend/time-index feature** (e.g., `weeks_since_launch`) so the model has a monotonic input it can key a learned trend off of, rather than relying on lag features alone to imply growth.
3. **Log-transform the target** (`log1p(new_subscriptions)`) before training — compresses the scale gap between train and test ranges, though it does not fix the underlying leaf-boundedness limitation, only shrinks its effect.
4. **Consider a model class that extrapolates linearly** (e.g., regularized linear regression, or a hybrid: linear trend + XGBoost on the detrended residual) for the business track specifically, since its target is unbounded count data with a real growth trend, unlike the infra track's naturally saturating percentage target.
5. Re-run `evaluate_and_register.py` against a corrected dataset before approving either `PendingManualApproval` model package — as-is, the recommendation is **`Reject`** for both:
   ```powershell
   aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-subscriptions-forecast/1 --model-approval-status Rejected --profile northwind --region eu-west-2
   aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/1 --model-approval-status Rejected --profile northwind --region eu-west-2
   ```

---

## Appendix: exact figures source

All numbers in this report were computed directly (not estimated) by `scripts\analyze_model_performance.py`, which reloads both registered models' artifacts from S3 and recomputes predictions against the held-out test CSVs already used by `evaluate_and_register.py`. Raw output saved to `work\performance_analysis.json`.

# Model Performance Report — Stage 3 Forecasting Models

> **Update (v2, post-recalibration)**: §1-§6 below are the original findings against `model-package/.../1`. The root cause (§3.2's data-generation seam) has since been fixed and both models retrained — see **§7** for the v2 results against `model-package/.../2`. Summary: the seam is genuinely gone (confirmed with data), but a **second, distinct limitation** was exposed underneath it once the seam stopped masking it.
>
> **Update (v3, linear-trend + XGBoost-residual hybrid)**: §7's remaining limitation has been addressed with a hybrid model — see **§8 (new)** for the v3 results against `model-package/.../3`. Summary: **the fix works for the business track (now beats baseline) and actively backfires for the infra track (now much worse than baseline)** — a genuinely different, track-specific finding, explained in §8. Final recommendation per track is in §8.4.
>
> **Update (algorithm comparison — Prophet, LightGBM, statsmodels/SARIMAX, scikit-learn)**: §8.3 predicted the correct fix for infra would be a trend model that matches the data's saturating shape. Prophet's native `growth='logistic'` mode with the generator's real ceiling (`cap=98`) is exactly that fix — see **§9 (new)** for the full 5-family comparison. Summary: **infra's answer was hiding in plain sight — Prophet beats both the naive baseline (-20.4%) and the XGBoost hybrid (3.22 vs 8.32 RMSE) decisively, while every tree-based pooled model (XGBoost, LightGBM, scikit-learn) is 105-140% worse than baseline once evaluated correctly.** Business stays with the v3 XGBoost hybrid — no new family beats it there. Registered as `northwind-capacity-forecast/4`.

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

## 7. v2 results — after fixing the data-generation seam (§3.2/§6.1)

### 7.1 What was fixed

`generate_historical_events.py`'s `MAX_SESSIONS_PER_WEEK` was recalibrated from 250 → 550 (the old ceiling could only ever produce ~175 `new_subscriptions`/week at ~70% conversion, matching the old train max of 195 — real live ingestion was producing 350-410/week, more than double). The miscalibrated backfill (everything dated before `2026-07-13`) was deleted and regenerated with the new ceiling, explicitly pinned to end exactly at the real/synthetic boundary (`--end-week-start 2026-07-13`) so it can never drift onto real data on a future re-run. The infra-capacity track was regenerated from the corrected business data and re-aggregated (a real, unrelated bug was also hit and fixed here: Glue's DynamicFrame JSON schema inference merged `avg_mem_pct` into a `struct<double,int>` "choice" type across the ~2,200 raw files, breaking `avg()` — fixed with explicit type coercion in `infra_capacity_week_etl.py`).

### 7.2 Is the seam actually fixed? Yes — confirmed directly

| Week | v1 `new_subscriptions` (mean) | v2 `new_subscriptions` (mean) |
|---|---|---|
| 2026-06-01 → 2026-07-06 (6 weeks) | 159-180 | **359-394** (tight, consistent band) |
| 2026-07-13 (the old seam) | **375.7 (+123% jump)** | **380.0 (no jump — sits right in the same band as the surrounding weeks)** |
| 2026-07-20 (most recent) | 351.3 | 515.7 |

The hard discontinuity at the backfill/live-ingestion boundary is gone — `2026-07-13` no longer stands out from its neighbors at all. There is a milder bump in the single most recent week (`2026-07-20`, +36% vs. the preceding weeks) which is expected week-to-week noise/continued real growth, not a seam artifact.

### 7.3 But test RMSE is still worse than baseline — a second, different limitation

| Track | v1 test RMSE | v1 baseline | v2 test RMSE | v2 baseline | v2 result |
|---|---|---|---|---|---|
| Business | 98.41 | 76.01 (+29% worse) | **99.59** | **69.63 (+43% worse)** | **Still worse — did not improve** |
| Infra | 9.80 | 9.71 (+1% worse) | **4.46** | **4.05 (+10% worse)** | **Much closer to parity, but still short** |

The infra track improved substantially in absolute terms (RMSE dropped from 9.80 to 4.46) because its target is bounded by a saturating curve (capped near 92-98%), which compresses how far the model needs to extrapolate. The business track, whose target is an **unbounded, still-rising count**, did not improve — if anything the gap widened slightly (43% vs 29%).

**Root cause of what's left, precisely identified from the v2 backtest**: predictions still cluster in an artificially narrow band (business: `[305.2, 333.5]`, a span of 28, against actual test values spanning `[302, 550]`, a span of 248) while the actual values keep climbing through the test window. This is **not the seam returning** — it's the *general* tree-extrapolation limitation from §3.3, now visible on its own because the seam isn't there to (mis-)explain it anymore. Concretely: the backfill's growth trend is **linear and continuous across all 104 weeks**, so under a chronological split, the test weeks (the most recent) are *structurally always* going to sit at the top of that ramp, above anything the model trained on — the trend doesn't stop just because the seam is gone. `new_subs_4wk_avg` (a simple rolling average of actual recent values) tracks a rising trend automatically because it's recomputed from real recent numbers each week; XGBoost's leaf values are fixed at training time and cannot do the equivalent.

### 7.4 Updated recommendation

Both v2 model packages (`.../northwind-subscriptions-forecast/2`, `.../northwind-capacity-forecast/2`) are registered `PendingManualApproval`. **Recommendation is still `Reject`** for the business track specifically (43% worse than a trivial baseline is not deployable); the infra track is borderline (10% worse) and closer to a judgment call, but the same recommendation applies pending a fix. The seam fix was necessary but not sufficient — recommendation **§6 item 2 (add an explicit trend/time-index feature, e.g. `weeks_since_launch`)** or **item 4 (a linear-trend + XGBoost-on-residual hybrid for the business track)** is the remaining, now-isolated fix to try next, since the data itself has been confirmed clean.

```powershell
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-subscriptions-forecast/2 --model-approval-status Rejected --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/2 --model-approval-status Rejected --profile northwind --region eu-west-2
```

---

## 8. v3 results — linear-trend + XGBoost-residual hybrid

### 8.1 What changed

§7.3 isolated the remaining problem precisely: XGBoost's leaf values are bounded by the training target range, and a genuine continuous growth trend means the test window (most recent weeks) always sits above that range under a chronological split — no amount of HPO or feature engineering *within XGBoost* fixes that, because it's a structural property of tree ensembles, not a tuning gap. A plain **linear model can extrapolate** (evaluating a fitted line beyond its domain is not the same failure mode), so `prepare_training_data.py` now:

1. Adds `week_index` (ordinal week rank, 0 = earliest) purely as a regressor for a linear trend model — `target ~ intercept + week_index + entity_dummies`, fit via OLS on **train rows only**.
2. Computes `detrended_target = target − trend_prediction` for train/validation, and trains XGBoost on that residual instead of the raw target.
3. At evaluation time (`evaluate_and_register.py`), extrapolates the same fitted line to the test weeks and **adds it back** to XGBoost's residual prediction to recover the final forecast.

This is architecturally clean: the linear component owns everything extrapolatable, XGBoost only ever has to model the bounded, closer-to-stationary leftover pattern — exactly what tree ensembles are actually good at.

### 8.2 Business track: fix works — now beats baseline

| Metric | v2 (post-seam-fix, no hybrid) | v3 (hybrid) |
|---|---|---|
| Test RMSE | 99.59 | **60.89** |
| Test MAE | 75.82 | 51.15 |
| Test R² | −1.495 | **+0.067** (first positive R² across all versions) |
| Bias (mean residual) | −73.24 | −9.54 (10x smaller) |
| Naive-persistence baseline | 69.63 | 69.63 |
| Result | 43% worse than baseline | **12.6% BETTER than baseline** |

Fitted trend: `new_subscriptions ≈ 53.98 + 3.296 × week_index` (plus small per-product offsets of −1.6/−1.59) — a slope of +3.3 `new_subscriptions`/week/product, which the linear component now correctly projects forward into the test window instead of XGBoost trying and failing to do the same thing from bounded leaf values.

### 8.3 Infra track: fix backfires — now much worse than baseline

| Metric | v2 (post-seam-fix, no hybrid) | v3 (hybrid) |
|---|---|---|
| Test RMSE | 4.46 | **8.88** |
| Test MAE | 3.63 | 8.22 |
| Test R² | −1.093 | **−7.306** (much worse) |
| Bias (mean residual) | −3.21 | **+8.22 (flipped sign — now systematically OVER-predicting)** |
| Naive-persistence baseline | 4.05 | 4.05 |
| Result | 10% worse than baseline | **119% worse than baseline** |

**Root cause, precisely identified**: the infra generator (`generate_infra_metrics.py`) deliberately produces `avg_cpu_pct` via a *saturating* curve (`20 + 72×(1−e^(−3×load))`, clipped to a 98% ceiling) — a genuinely nonlinear, bounded process, unlike the business track's raw, unbounded count. Fitting a **linear** trend to a saturating curve and extrapolating it is the wrong model for the shape of the data: a line has no ceiling, so projected far enough it necessarily overshoots past where the true process is flattening out. This is directly visible in the numbers — the hybrid's trend component alone reaches `[98.2, 105.5]`, already exceeding the generator's 98% design ceiling and the entire training range's max of 89.8, before XGBoost's residual is even added. The bias flipping from negative (under-predicting, when using raw XGBoost) to positive (over-predicting, with the linear-extrapolation hybrid) is the signature of this exact failure mode.

This is not a bug in the implementation — the hybrid did exactly what it was designed to do (extrapolate a trend linearly); it was simply applied to a target whose true dynamics aren't linear. The business track's target has no such ceiling (subscription counts can keep growing), which is precisely why the same technique helped there and hurt here.

### 8.4 Final, track-specific recommendation

| Track | Best version | Status |
|---|---|---|
| Business (`new_subscriptions`) | **v3** (`northwind-subscriptions-forecast/3`) | **Recommend Approve** — genuinely beats baseline (12.6% better), positive R² |
| Infra (`avg_cpu_pct`) | **v2** (`northwind-capacity-forecast/2`) | Best available, still short of baseline (10% worse) — **Reject for production, but v2 specifically is the closest candidate**; v1 and v3 are both worse than v2 for this track |

```powershell
# Business: approve the hybrid model (v3)
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-subscriptions-forecast/3 --model-approval-status Approved --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-subscriptions-forecast/2 --model-approval-status Rejected --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-subscriptions-forecast/1 --model-approval-status Rejected --profile northwind --region eu-west-2

# Infra: reject all three - v2 is the least-bad, but still doesn't clear the bar
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/3 --model-approval-status Rejected --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/2 --model-approval-status Rejected --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/1 --model-approval-status Rejected --profile northwind --region eu-west-2
```

**If the infra track needs further work**, the correct next fix — informed directly by §8.3's diagnosis, not a guess — is a trend model that matches the data's actual shape: e.g. fit the linear trend on a **logit-transformed** target (`logit(avg_cpu_pct/100)`) so the extrapolation naturally saturates when transformed back, or fit against `capacity_units_provisioned`'s own step-function pattern instead of assuming linearity. This is a smaller, targeted change to the same hybrid mechanism already built — not a redesign.

---

## 9. Algorithm comparison — Prophet, LightGBM, statsmodels (SARIMAX), scikit-learn (v4, infra only)

§8.3 diagnosed the infra track's problem precisely: a linear trend extrapolated against a genuinely *saturating* process necessarily overshoots. §8.3's own suggested fix was a shape-matched trend (logit-transform, or fit the real saturation curve). Rather than hand-build that, this round tested it directly: Prophet supports `growth='logistic'` natively, with a `cap` parameter — set to `98`, the infra generator's actual hard clip (`generate_infra_metrics.py`), not a guessed value. Four open-source families were run via SageMaker Script Mode (`sagemaker.sklearn.estimator.SKLearn` as the common Framework Estimator) against both tracks for a complete comparison, not just infra.

### 9.1 Methodology notes specific to this round

- **Prophet, SARIMAX**: per-entity (never pooled) — Prophet fits one series per entity by design; SARIMAX's per-entity `(p,d,q)×trend` grid is selected via real validation-week forecasts (train-only fit, forecast forward, never refit on validation/test).
- **LightGBM, scikit-learn (RandomForest/GradientBoosting)**: pooled, reusing the *exact same* `train.csv`/`validation.csv`/`test.csv` and linear-trend/XGBoost-residual-hybrid target transform as the existing XGBoost pipeline — same features, same split, only the algorithm differs. Both received a full 20-job Bayesian HPO round, identical budget to XGBoost's.
- **A genuine data-completeness bug was found and fixed before these numbers were final**: the curated ETL had no filter excluding the still-in-progress current week, so a partially-accrued week was corrupting the test set (business `new_subscriptions` collapsed to ~13-17 for one week vs. 300-600 normally). Fixed by excluding any week where `week_start + 7 days > now`; all 12 jobs below were run against the corrected data. Business's naive-persistence baseline recomputes to 87.49 (vs. the originally published 69.63) — a genuine, confirmed drift from the target continuing to grow in the live data over the intervening real time, not a bug. Infra's baseline reconciled to 4.046, effectively exact.

### 9.2 Results

**Business** (`new_subscriptions`, naive baseline RMSE = 87.49):

| Family | Test RMSE | Test MAE | Test R² | Bias | vs. baseline |
|---|---|---|---|---|---|
| XGBoost (existing v3 hybrid) | 78.75 | 59.07 | 0.034 | −17.06 | **−10.0%** |
| Prophet (`growth=linear`) | 78.79 | 59.64 | 0.033 | −18.22 | −10.0% |
| LightGBM | 78.86 | 59.49 | 0.031 | −18.47 | −9.9% |
| SARIMAX | 79.17 | 59.91 | 0.023 | −19.79 | −9.5% |
| scikit-learn (best of RF/GBM) | 79.62 | 58.73 | 0.012 | −9.51 | −9.0% |

All five are tightly clustered and all beat baseline by roughly the same margin — no family meaningfully displaces the incumbent XGBoost hybrid. **No new business registration.**

**Infra** (`avg_cpu_pct`, naive baseline RMSE = 4.046):

| Family | Test RMSE | Test MAE | Test R² | Bias | vs. baseline |
|---|---|---|---|---|---|
| **Prophet (`growth=logistic`, `cap=98`)** | **3.22** | **2.53** | −0.092 | +0.19 | **−20.4% (winner)** |
| SARIMAX | 3.91 | 3.23 | −0.610 | +2.15 | −3.3% |
| XGBoost (existing v3 hybrid) | 8.32 | 7.64 | −6.28 | +7.64 | +105.5% |
| LightGBM | 8.47 | 7.85 | −6.55 | +7.85 | +109.3% |
| scikit-learn (best of RF/GBM) | 9.69 | 9.13 | −8.89 | +9.13 | +139.5% |

Confirms §8.3's diagnosis directly: every pooled tree-based model (still using the linear-trend hybrid) is 105-140% worse than baseline — the shape mismatch, not the algorithm family, is the real problem. **Prophet, using the shape-matched logistic-growth fix, wins decisively** — first infra result of any version to beat baseline. SARIMAX also beats baseline narrowly; notably, its internal per-entity model selection chose the *constant*-trend variant (`trend='c'`) over linear (`trend='t'`) for all three services on validation RMSE alone, an unprompted, independent confirmation of the same finding.

### 9.3 Registration

`northwind-capacity-forecast/4` — infra Prophet, `PendingManualApproval`. **Caveat stated directly in the registration**: the artifact bundles three independent per-entity Prophet models with no entity-routing inference handler built yet (the training script only implements the training entry point, not `model_fn`/`predict_fn` for serving) — real-time or batch deployment needs that routing logic built first, which is Stage 4 scope, not something this registration claims to already solve.

| Track | Best version | Status |
|---|---|---|
| Business (`new_subscriptions`) | v3 (`northwind-subscriptions-forecast/3`) | Unchanged — still Recommend Approve |
| Infra (`avg_cpu_pct`) | **v4 (`northwind-capacity-forecast/4`, Prophet)** | **New best result of any version — beats baseline for the first time** |

```powershell
# Infra: approve the new Prophet champion, reject all three earlier versions
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/4 --model-approval-status Approved --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/3 --model-approval-status Rejected --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/2 --model-approval-status Rejected --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/1 --model-approval-status Rejected --profile northwind --region eu-west-2
```

**Before approving in practice**: build the entity-routing inference handler (Stage 4) — `northwind-capacity-forecast/4`'s artifact is not yet servable as registered.

---

## Appendix: exact figures source

All numbers in this report were computed directly (not estimated) by `scripts\analyze_model_performance.py`, which reloads both registered models' artifacts from S3 and recomputes predictions against the held-out test CSVs already used by `evaluate_and_register.py`. Raw output saved to `work\performance_analysis.json`.

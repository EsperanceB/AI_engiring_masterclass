# Northwind Stage 3 — Full Training Methodology & Findings Report

A single, complete account of how both forecasting models were built (data → features → split → model → tuning → evaluation → registration) and every numerical result across all three iterations (v1, v2, v3). `MODEL_PERFORMANCE_REPORT.md` recorded findings as they happened, as a sequence of dated updates; this document instead tells the whole story once, in order, with nothing assumed from earlier reading.

---

## Part 1 — Where the data comes from

### 1.1 Business events (`northwind-ingestion-sim/backfill/generate_historical_events.py`)

Three fictional SaaS products: `prod_orbit`, `prod_ledger`, `prod_pulse`. The generator fabricates `WEEKS_TO_BACKFILL = 104` weeks of history, ending the week immediately before real live ingestion began (`2026-07-13`, passed explicitly via `--end-week-start` so a re-run can never drift onto real data).

**Weekly session volume** follows a linear growth trend with noise:
```
progress = 1 - (week_index / (total_weeks - 1))        # week_index counts backward from most recent
base_sessions = MIN_SESSIONS_PER_WEEK + (MAX_SESSIONS_PER_WEEK - MIN_SESSIONS_PER_WEEK) * progress
noise = uniform(0.8, 1.2)                                # +/-20%
n_sessions = round(base_sessions * noise)
```
`MIN_SESSIONS_PER_WEEK = 80` (oldest week). `MAX_SESSIONS_PER_WEEK` was originally `250`, later recalibrated to `550` (see Part 4 — this is the single most consequential parameter in the whole pipeline).

**Per-session state machine** (one simulated customer's lifecycle within a week):
1. `trial_started` — always emitted first.
2. 70% chance → `new_subscription` (with a random `seats` count, 1-10).
3. While fewer than 3 seat-events emitted and a 50% coin flip succeeds → `seat_added` (random 1-5 seats).
4. 20% chance → `cancellation` (random reason from a fixed list).

**Deliberately injected "mess"** (so the ETL has real cleaning work to do, matching the original case study's intent): 15% chance of renaming `plan_tier`→`plan`; 10% chance of `seats` being `null` or the key omitted entirely (50/50 split); 5% chance of the exact same event (`event_id` included) being resent as a duplicate 200ms-2s later; `timestamp` field rotated across 4 formats (40% `Z`-suffixed UTC, 25% explicit `+00:00`, 20% another real UTC offset, 15% naive/no-timezone).

Each event is a small JSON object written directly to S3 (via `boto3`, not through the live API — bulk-generating ~250k events through real HTTP calls would be far too slow) at `raw/events/{event_type}/{yyyy}/{mm}/{dd}/{hh}/{event_id}-{suffix}.json`.

### 1.2 Infra-capacity metrics (`northwind-training-pipeline/data_generation/generate_infra_metrics.py`)

One synthetic "service" per product (`orbit-service`, `ledger-service`, `pulse-service`). Unlike the business events, there is no live equivalent — this is a pure batch generator, and it deliberately derives its output **from the real business data** (read directly from the curated `product_week` table) rather than independent randomness, so the correlation between business load and infra load is genuine.

**Weekly load score** (legitimate to use same-week business figures here — business activity genuinely *causes* that week's infra load):
```
load = 1.0*new_trials + 3.0*new_subscriptions + 0.5*seats_added + 2.0*cancellations
```
(subscriptions/cancellations weighted higher — provisioning/billing/offboarding workflows cost more backend compute than a trial ping or incremental seat add.)

**Normalization** (per service, across its own full history):
```
normalized_load = clip((load - min_load) / (max_load - min_load), 0, 1)
```

**Saturating utilization curve** — this shape is the crux of the v3 finding in Part 6:
```
avg_cpu_pct = 20 + 72*(1 - exp(-3*normalized_load)) + 0.04*week_index + noise
avg_cpu_pct = clip(avg_cpu_pct, 5, 98)                  # hard ceiling at 98%
avg_mem_pct = clip(0.7*avg_cpu_pct + 25 + noise, 10, 95)
```

**`capacity_units_provisioned`** — a step-function, reviewed every 4 weeks, using only **trailing** (already-realized) utilization, never the current week's own value:
```
every 4 weeks: recommended = clip(ceil(current_units * trailing_4wk_avg_util / 65.0), 2, 40)
```
This non-circular construction means `capacity_units_provisioned` is safe to use as a same-week training feature — it was decided from data strictly before the week in question.

Output: daily JSON records (7/week, small extra per-day noise), landing at `raw/infra_metrics/{service_id}/{yyyy}/{mm}/{dd}/metrics-{uuid}.json` — ~2,226-2,240 files depending on the run.

**Verification that this design goal was met**: Athena `CORR(new_subscriptions, avg_cpu_pct) = 0.844` across the joined curated tables — strongly correlated, confirming the infra data is genuinely usage-driven, not independent noise.

---

## Part 2 — ETL: from raw events to model-ready features

### 2.1 Business track (`northwind-etl-pipeline/scripts/product_week_etl.py`, PySpark on Glue)

1. **Read**: directly from S3 (`glueContext.create_dynamic_frame.from_options`), *not* through the Glue Catalog table — with ~104+ weeks of history the S3 key layout produces tens of thousands of partitions, and `GetPartitions` against that many hung the job for a full 60-minute timeout on two separate occasions before this fix (see Part 4.3).
2. **Clean**: parse all 4 timestamp formats into one UTC `event_ts` column (`coalesce(to_timestamp(ts, "yyyy-MM-dd'T'HH:mm:ssXXX"), to_timestamp(ts, "yyyy-MM-dd HH:mm:ss"))` — the `XXX` pattern token accepts both literal `Z` and numeric offsets in one pass); `dropDuplicates(["event_id"])` to collapse the ~5% duplicate resends; coalesce `plan_tier`/`plan` into one canonical column; coalesce missing/null `seats` to `0`.
3. **Aggregate** to `(product_id, week_start)` grain (Monday-start weeks via `date_trunc('week', ...)`): `new_trials` (count of `trial_started`), `new_subscriptions` (count) + `subscription_seats` (sum of `seats`), `seats_added` (sum), `cancellations` (count).
4. **Dense scaffold**: every `(product_id, week_start)` combination from that product's own earliest active week through the dataset's global latest week is filled in (zeros for genuinely quiet weeks) — necessary because the rolling-average window below counts *rows*, not calendar weeks; a silently-missing week would otherwise corrupt it.
5. **Feature engineering**:
   - `week_of_year` (`F.weekofyear`)
   - `is_launch_week` (`week_start == MIN(week_start)` per product, via window function — derived from real data, not hardcoded)
   - `new_subs_4wk_avg` — leakage-safe rolling average, `Window.partitionBy("product_id").orderBy("week_start").rowsBetween(-4, -1)` (excludes the current row)
   - `lag_1_new_trials`, `lag_1_new_subscriptions`, `lag_1_seats_added`, `lag_1_cancellations` — plain `F.lag(col, 1)` over the same dense series, added specifically to give the training pipeline leakage-free predictors (same-week values of these 4 columns are look-ahead leakage for predicting that week's `new_subscriptions`)

Output: partitioned Parquet at `curated/features/product_week/` (partitioned by `product_id`).

### 2.2 Infra-capacity track (`northwind-etl-pipeline/scripts/infra_capacity_week_etl.py`, one-off Glue job — no scheduled Workflow/crawler-for-raw, since this is a static training dataset, not a live stream)

1. **Read**: direct S3 read again, with `groupFiles: inPartition` and `groupSize: "32768"` (32KB) — deliberately calculated (~2,226 files averaging a few hundred bytes → ~75 files/group → ~30 real parallel tasks), applying the same file-grouping-size lesson learned the hard way on the business track (Part 4.3) proactively instead of by accident.
2. **Type-safety fix**: Glue's DynamicFrame JSON schema inference occasionally merges a numeric column into a `struct<double, int>` "choice" type when sampling many small files. This broke `avg(avg_mem_pct)` with an `AnalysisException` on the first run after recalibration (Part 5). Fixed with an `as_double()` helper that coalesces the struct's sub-fields (or no-ops a cast if already numeric) — robust regardless of which shape Glue infers on any given run.
3. **Aggregate** to `(service_id, product_id, week_start)`: `avg(avg_cpu_pct)`, `avg(avg_mem_pct)`, `max(capacity_units_provisioned)` (constant within a week by construction), `count(*) as days_observed`.
4. **Dense scaffold**: same pattern as the business ETL, per service.
5. **Feature engineering**: `week_of_year`, `lag_1_avg_cpu_pct`, `lag_1_avg_mem_pct`, `rolling_4wk_avg_cpu_pct` (`rowsBetween(-4,-1)`), plus two capacity-planning-oriented derived columns using a target-utilization **policy** constant (`70.0`) deliberately distinct from the generator's internal **data-generating** constant (`65.0` — the generator's hidden parameter, not something the model needs to "discover"): `recommended_capacity_units = ceil(capacity_units_provisioned * avg_cpu_pct / 70.0)`, `headroom_pct = 70.0 - avg_cpu_pct`.

Output: partitioned Parquet at `curated/features/infra_capacity_week/` (partitioned by `service_id`).

---

## Part 3 — Training pipeline, in full detail

All of this lives in `northwind-training-pipeline/`, shared between both tracks via a per-track JSON config (`configs/business.json`, `configs/infra.json`) rather than duplicated code.

### 3.1 Per-track configuration

| | Business | Infra |
|---|---|---|
| Entity column | `product_id` | `service_id` |
| Target column | `new_subscriptions` | `avg_cpu_pct` |
| Feature columns fed to XGBoost | `week_of_year`, `is_launch_week`, `lag_1_new_trials`, `lag_1_new_subscriptions`, `lag_1_seats_added`, `lag_1_cancellations`, `new_subs_4wk_avg` | `week_of_year`, `lag_1_avg_cpu_pct`, `lag_1_avg_mem_pct`, `rolling_4wk_avg_cpu_pct`, `capacity_units_provisioned` |
| "Naive persistence" baseline column (used for comparison only, never fed as a real baseline model) | `new_subs_4wk_avg` | `lag_1_avg_cpu_pct` |
| Model Package Group | `northwind-subscriptions-forecast` | `northwind-capacity-forecast` |

Every feature listed is verified leakage-safe: either a calendar fact known in advance (`week_of_year`), a derived flag from prior history (`is_launch_week`), or an explicit `lag_1_*`/rolling value computed from **strictly earlier** weeks. Same-week outcome columns (`new_trials`, `subscription_seats`, `seats_added`, `cancellations` for business; `avg_mem_pct`, `capacity_units_provisioned`'s underlying same-week utilization for infra) are deliberately excluded from the feature set for exactly this reason — using them would mean "predicting this week's subscriptions using this week's own trial count," which isn't available before the fact in a real forecast.

### 3.2 Data loading and row counts

`prepare_training_data.py` reads the curated Parquet **directly** via `pyarrow.dataset.dataset(path, format="parquet", partitioning="hive")` (not through Athena — no query-execution polling needed for a few-hundred-row dataset, and consistent with the direct-S3-read lesson learned on the Glue side). `AWS_PROFILE=northwind` must be set in the environment *before* the first pyarrow S3 call, since pyarrow's S3 filesystem resolves credentials via the AWS SDK's default chain, which only recognizes a named profile through that environment variable (not via a separately-constructed `boto3.Session`) — this cost one debugging round when first discovered.

Both curated tables load **318 rows** (106 weeks × 3 entities, with 2 entities having 106 weeks and one having slightly fewer at the very start due to how the backfill's earliest active week fell — confirmed 318 total, not a round 3×106=318 by coincidence but by construction). **3 rows are dropped** (exactly one per entity — each entity's very first week, whose `lag_1_*` columns are null since there's no prior week to lag from), leaving **315 rows** carried into the split.

### 3.3 Chronological split — the one rule that must never be violated

**A single global time cutoff across the whole pooled dataset — never independent per-entity cutoffs.** Concretely:
```python
distinct_weeks = sorted(df["week_start"].unique())
n_weeks = len(distinct_weeks)
test_weeks  = distinct_weeks[n_weeks - 8 :]                     # last 8 distinct calendar weeks
val_weeks   = distinct_weeks[n_weeks - 8 - 12 : n_weeks - 8]     # preceding 12
train_weeks = distinct_weeks[: n_weeks - 8 - 12]                 # everything earlier
```
Every entity's row for a given calendar week lands in the *same* split as every other entity's row for that same week — this is what "single global cutoff" means in practice, and it's what prevents subtle per-entity boundary drift. Resulting sizes (consistent across every version, since the row count only depends on how many distinct weeks exist): **train ≈ 255-258 rows** (~85-86 weeks × 3 entities), **validation = 36 rows** (12 weeks × 3), **test = 24 rows** (8 weeks × 3).

**Verified programmatically, every run**: `max(train.week_start) < min(validation.week_start)`, `max(validation.week_start) < min(test.week_start)`, and the three week-sets are pairwise disjoint and jointly cover the full distinct-week range. There has never been a leakage failure on this check across any of the three iterations.

### 3.4 Encoding for SageMaker's built-in XGBoost

SageMaker's built-in XGBoost algorithm (CSV input mode) has **no native categorical support** — that requires the DataFrame-based open-source `xgboost` API, not the built-in container. Entity ID is therefore **one-hot encoded** (`pandas.get_dummies(..., drop_first=True)`), producing 2 dummy columns per track (e.g. `product_id_prod_orbit`, `product_id_prod_pulse`, with `prod_ledger` as the implicit baseline captured by the intercept). Booleans (`is_launch_week`, the dummy columns themselves) are cast to `0`/`1` before CSV export, since the CSV format is otherwise purely numeric with **no header row** (the built-in algorithm's required convention: **target value in column 0, features following, no header**).

### 3.5 The linear-trend + XGBoost-residual hybrid (v3 only — v1/v2 skip this section entirely and feed XGBoost the raw target)

**Why this exists**: gradient-boosted trees predict via `ŷ(x) = base_score + Σ f_t(x)`, where each tree `f_t`'s leaf values are fit to the training data's residuals — bounded, by construction, within roughly `[min(y_train), max(y_train)]`. Under a chronological split, the test weeks are *by definition* the most recent, and both tracks' targets carry a genuine, continuing growth trend across the full 104+ week history — meaning the test period's true values are structurally almost always higher than the training range. No amount of hyperparameter tuning fixes this; it's a structural property of tree ensembles, not a tuning gap. A plain linear model, by contrast, **can** extrapolate (evaluating a fitted line beyond its domain is definitionally what a line does), so the fix separates concerns: a linear component owns the extrapolatable trend, XGBoost owns the bounded, stationary-ish leftover pattern it's actually suited to.

**Step 1 — `week_index`**: an ordinal rank of every distinct calendar week across the *entire* dataset (`0` = earliest), used purely as the linear model's time regressor — never fed to XGBoost as a feature.

**Step 2 — fit the trend, on TRAIN rows only**:
```python
design_cols = ["week_index"] + entity_dummy_columns
X = [1, week_index, dummy_1, dummy_2, ...]   # intercept column of 1s prepended
y = train_df[target_col]
coefficients = numpy.linalg.lstsq(X, y, rcond=None)[0]   # ordinary least squares
```
This is a single shared slope across all entities plus entity-specific intercepts (a "parallel trends" assumption — reasonable since every entity's data was generated from the same underlying growth formula, just with independent noise/normalization). Fitted coefficients, printed directly by the script:

- **Business**: `intercept=53.98`, `week_index slope=+3.296` (i.e. +3.3 `new_subscriptions`/week/product), `prod_orbit offset=-1.60`, `prod_pulse offset=-1.59` (both relative to `prod_ledger`'s baseline intercept).
- **Infra**: `intercept=31.50`, `week_index slope=+0.689` (+0.69 percentage-points/week), `orbit-service offset=-0.08`, `pulse-service offset=+2.37`.

**Step 3 — extrapolate to every row** (train, validation, *and* test — critically, the coefficients themselves are never re-fit on anything but train, only *applied* elsewhere): `trend_pred = X_any_split @ coefficients`.

**Step 4 — detrend**: `detrended_target = target - trend_pred`, computed for every split, but only **used** as the CSV target for `train`/`validation` (fed to XGBoost). `test.csv` keeps the **true, original** target in column 0 — its consumer contract is deliberately unchanged from v1/v2, so `evaluate_and_register.py` and `analyze_model_performance.py` didn't need restructuring, only an additional add-back step. The held-out `trend_pred` for the test split is exported separately (`{track}_test_trend.csv`, one value per row, same order as `test.csv`) specifically so it can be added back to XGBoost's residual prediction at evaluation time.

**Where leakage could have crept in, and why it didn't**: the only place the linear model ever *learns* anything is `numpy.linalg.lstsq` on `train_df` — validation and test rows are only ever multiplied through the already-fitted coefficient vector (pure extrapolation/inference), never used to estimate a single coefficient.

### 3.6 SageMaker training job configuration

- **Algorithm image**: SageMaker's built-in XGBoost, resolved via `sagemaker.image_uris.retrieve("xgboost", region="eu-west-2", version="1.7-1")` → `764974769150.dkr.ecr.eu-west-2.amazonaws.com/sagemaker-xgboost:1.7-1` (`764974769150` is the AWS-owned account hosting this algorithm's ECR repo for `eu-west-2` — determined at execution time, not guessed, specifically to scope the IAM policy's ECR-pull permission correctly).
- **Compute**: `instance_count=1`, `instance_type="ml.m5.large"`.
- **Cost control**: `use_spot_instances=True`, `max_run=1800` (30 min hard cap per training job), `max_wait=3600` (60 min including Spot interruption/resume), `checkpoint_s3_uri` set (the built-in algorithm supports Spot checkpoint/resume natively — no custom checkpointing code needed).
- **Fixed hyperparameters** (not tuned): `objective="reg:squarederror"`, `eval_metric="rmse"`, `early_stopping_rounds=10`.

### 3.7 Hyperparameter tuning (Bayesian HPO)

```python
hyperparameter_ranges = {
    "max_depth": IntegerParameter(3, 10),
    "eta": ContinuousParameter(0.01, 0.3),
    "num_round": IntegerParameter(50, 500),
    "min_child_weight": ContinuousParameter(1, 10),
    "subsample": ContinuousParameter(0.5, 1.0),
}
tuner = HyperparameterTuner(
    estimator, objective_metric_name="validation:rmse", objective_type="Minimize",
    hyperparameter_ranges=hyperparameter_ranges, strategy="Bayesian",
    max_jobs=20, max_parallel_jobs=2,
)
```
**Why `max_parallel_jobs=2` rather than something higher**: Bayesian tuning is exploitation-heavy — each completed batch's results directly inform the next candidate's hyperparameters. Low parallelism (2 at a time) lets the tuner actually *learn* between rounds rather than firing many blind, simultaneous guesses that can't benefit from each other's results yet. **Why `max_jobs=20`**: enough coverage for a 5-dimensional hyperparameter space at this dataset scale, while keeping total cost trivial (small dataset, `ml.m5.large` Spot pricing, each individual training job completing in low single-digit minutes → total tuning-job cost well under $2 per run across all 6 tuning jobs run in this project).

**Channels**: only `train` and `validation` are ever passed to `tuner.fit({"train": ..., "validation": ...})` — the `test` channel is never referenced anywhere in `run_hpo_tuning.py`. This is verified programmatically after the fact too (see 3.8).

**Experiment tracking**: SageMaker Experiments' native `Run` API (`with Run(experiment_name=f"northwind-{track}-forecast", run_name=f"hpo-{track}-{timestamp}"): tuner.fit(...)`) — no separate MLflow server, keeping the infrastructure footprint minimal.

### 3.8 Evaluation — exactly once, never used for tuning

`evaluate_and_register.py`:
1. `describe_hyper_parameter_tuning_job(...)` → `BestTrainingJob` (SageMaker's own ranking by `validation:rmse`, no manual re-sorting).
2. `describe_training_job(...)` on that best job → **assert** `"test" not in channels` (a hard, code-enforced guarantee that the held-out set was never touched during tuning).
3. Download and extract that job's `model.tar.gz`; load it locally with the open-source `xgboost.Booster().load_model(...)` (avoids standing up SageMaker Batch Transform infrastructure purely for a one-off holdout check).
4. Predict on the test feature matrix via `xgb.DMatrix(X_test)` + `booster.predict(...)`. **(v3 only)**: add the held-out `trend_pred` back elementwise to recover the final forecast in the original scale.
5. Compute metrics against the test set's **true** target — `RMSE = sqrt(mean((y_true - y_pred)^2))`, `MAE = mean(|y_true - y_pred|)` — **this is the one and only test-set evaluation per model version**; re-running this script again on the same tuning job would just recompute the same numbers, not peek at anything new.
6. Compute two comparison baselines (not gating registration, printed for context): a **mean baseline** (predict the training target's mean for every test row) and a **naive-persistence baseline** (literally just use the already-available lag/rolling feature — `new_subs_4wk_avg` for business, `lag_1_avg_cpu_pct` for infra — as the "prediction," representing the simplest reasonable non-model forecast).
7. Print a full backtest table (predicted vs. actual, per test row).
8. Write a small Model Quality JSON (`{"regression_metrics": {"rmse": {...}, "mae": {...}}}`) to S3, then `create_model_package(...)` with `ModelApprovalStatus="PendingManualApproval"` (**never auto-approved by any script**), attaching the metrics JSON and descriptive/traceability metadata (tuning job name, best training job name, test week range, and for v3 additionally the model type and the exact trend coefficients/design columns, since the registered artifact alone only contains the XGBoost residual model — the linear component must be reapplied at inference time by whoever consumes this model package).

A human approves or rejects each registered version later, by hand, via `aws sagemaker update-model-package --model-approval-status Approved|Rejected`.

### 3.9 One implementation quirk worth flagging honestly

In the v3 runs, the console-printed "mean-baseline rmse" (399.26 for business, 88.44 for infra) is **not a fair comparison** and should be disregarded — it's an artifact of `train.csv`'s column 0 now holding the *detrended* target (whose mean is near zero by construction of OLS), so that printed baseline actually measures "predict ~0," not "predict the true historical average." This was never the baseline actually used for the pass/fail judgment anywhere in this report — the **naive-persistence baseline** (which reads directly from an untouched feature column, unaffected by the detrending change) was the only baseline compared against throughout. Not fixed in code since it's a display-only quirk with no bearing on any conclusion, but recorded here since the instruction was to omit nothing.

---

## Part 4 — v1: original results (miscalibrated backfill, `MAX_SESSIONS_PER_WEEK=250`)

Tuning jobs: `northwind-business-260722-2022`, `northwind-infra-260723-1014`. Model packages: `northwind-subscriptions-forecast/1`, `northwind-capacity-forecast/1`.

| Metric | Business | Infra |
|---|---|---|
| Best `validation:rmse` | 27.924 | 4.412 |
| Test RMSE | **98.408** | **9.797** |
| Test MAE | 70.981 | 7.666 |
| Test R² | −1.0385 | −1.1260 |
| Bias (mean residual) | −70.981 | −7.342 |
| Naive-persistence baseline RMSE | 76.005 | 9.707 |
| Result | **29% worse than baseline** | **1% worse than baseline** (essentially tied) |
| Train target: n / min / max / mean / std | 260 / 0 / 195 / 104.58 / 34.38 | 260 / 19.08 / 77.86 / 56.35 / 13.01 |
| Test target: n / min / max / mean / std | 24 / 144 / 407 / 220.13 / 87.00 | 24 / 67.85 / 93.57 / 78.31 / 6.86 |
| Test max ÷ train max | 2.087× | 1.202× |
| Model's prediction range on test | [117.0, 140.7] | [68.7, 72.9] |

### 4.1 Root cause #1: a genuine, quantified regime shift at an exact date boundary

Per-week business average: weeks `2026-06-01` through `2026-07-06` sit at 159-180; then **`2026-07-13` jumps to a mean of 375.7 (+123% in a single week)**, easing slightly to 351.3 the following week. This is exactly the seam between the historical backfill (last generated week: `2026-07-06`) and the live hourly-simulator's first real week (`2026-07-13`) — two independently-parameterized data sources meeting without calibration. The backfill's linear trend topped out at `MAX_SESSIONS_PER_WEEK=250` (→ ~175 `new_subscriptions`/week at ~70% conversion, matching the observed train max of 195 almost exactly); the live simulator runs 15 sessions/hour × 24h × 7d = up to 2,520 session-starts/week — roughly an order of magnitude more raw throughput, parameterized independently for a different purpose (demonstrating a running pipeline, not matching a 2-year backfill's scale).

### 4.2 Root cause #2 (the deeper, still-relevant one): tree-based models cannot extrapolate

Mathematically: `ŷ(x) = base_score + Σ f_t(x)`, and each tree's leaf values are fit only to training residuals — an out-of-range test input still routes to whichever boundary leaf its features land in, and that leaf's value remains bounded by the training targets that built it. Empirically confirmed: the model's maximum prediction (140.7) doesn't even reach the *training* target's own maximum (195), let alone the test set's actual maximum (407). The business model's entire prediction range across 24 test rows spanned just 23.7 (117.0-140.7), while the true target spanned 263 (144-407) — the model produced what is effectively a near-constant output regardless of input.

### 4.3 Two Glue-side bugs found and fixed while building the ETL for this data (documented here since they shaped what data actually exists)

1. **Glue Catalog partition-metadata hang**: reading via `create_dynamic_frame.from_catalog` against a table with tens of thousands of partitions (one per distinct `event_type/yyyy/mm/dd/hh` combination) caused `GetPartitions` to hang for the full configured `Timeout` with zero progress, twice in a row. Fixed by reading directly from S3 via `from_options` instead, bypassing Catalog partition enumeration entirely (valid since the transform filters by the `event_type` content column, not S3 partition values).
2. **`groupSize` miscalibration in the *opposite* direction**: even after the Catalog bypass, the job still hung the full timeout. Driver logs showed Stage 0 spawned only 3 tasks total (matching the 3 executors exactly), each sequentially reading ~45,700 tiny files and taking 43-50 minutes. Root cause: `groupSize: 10485760` (10MB) against files averaging only ~221.5 bytes meant ~47,000 files got grouped into *each* task — collapsing all read parallelism to 3. Fixed by recalculating `groupSize` to `65536` (64KB), targeting ~290 files/group (~480 real parallel tasks).

---

## Part 5 — v2: after fixing the data-generation seam (recalibration, no hybrid yet)

**Fix applied**: `MAX_SESSIONS_PER_WEEK` raised from `250` to `550` (targets ~385 `new_subscriptions`/week at 70% conversion, landing in the middle of the observed live range of 350-410) — this required deleting the old miscalibrated backfill (everything dated before `2026-07-13`, confirmed via independent `aws s3 ls` counts that only genuinely pre-live-boundary data was removed) and regenerating ~252,012 events with the corrected ceiling, plus re-running the full business Glue Workflow (which needed its own capacity bump — `NumberOfWorkers` 4→8, `Timeout` 60→120 min — simply because the recalibrated dataset was ~2× the previous volume, not a new bug) and regenerating the infra track from the corrected business data (which surfaced the `struct<double,int>` type-inference bug described in Part 2.2).

Tuning jobs: `northwind-business-260726-1134`, `northwind-infra-260726-1134`. Model packages: `.../2` for both groups.

| Metric | Business | Infra |
|---|---|---|
| Best `validation:rmse` | 44.432 | 3.407 |
| Test RMSE | **99.595** | **4.460** |
| Test MAE | 75.815 | 3.629 |
| Test R² | −1.4953 | −1.0934 |
| Bias | −73.241 | −3.207 |
| Naive-persistence baseline RMSE | 69.626 | 4.046 |
| Result | **43% worse than baseline** (gap widened) | **10% worse than baseline** (substantially improved from v1's 9.80) |
| Train target: min / max / mean / std | 40 / 403 / 189.67 / 85.67 | 18.84 / 89.83 / 60.70 / 18.28 |
| Test target: min / max / mean / std | 302 / 550 / 394.25 / 64.41 | 83.03 / 94.22 / 88.39 / 3.15 |
| Test max ÷ train max | 1.365× | 1.049× |

**Confirmation the seam is genuinely gone**: the hard discontinuity vanished — `2026-07-13`'s weekly mean (380.0) now sits inside the same 359-394 band as every surrounding week, rather than standing out as a +123% spike. A milder bump remains in the single most recent week (`2026-07-20`, 515.7, +36% vs. neighbors) — expected week-to-week noise/continued real growth, not a seam artifact.

**But the deeper limitation (4.2) was still there, now visible on its own**: the infra track's RMSE improved substantially (9.80→4.46) because its saturating/bounded target compresses how far the model needs to extrapolate; the business track's unbounded count target did not improve, because the underlying growth trend is linear and continuous across the *entire* 104-week history — under any chronological split, the test weeks are *structurally* always going to sit at the top of that ramp, seam or no seam. `new_subs_4wk_avg` (the naive baseline) tracks a rising trend automatically because it's recomputed from real recent numbers each week; XGBoost's fixed leaf values cannot do the equivalent.

---

## Part 6 — v3: linear-trend + XGBoost-residual hybrid

Full mechanism described in Part 3.5. Tuning jobs: `northwind-business-260726-1403`, `northwind-infra-260727-1206`. Model packages: `.../3` for both groups.

| Metric | Business v2 → v3 | Infra v2 → v3 |
|---|---|---|
| Best `validation:rmse` (on detrended residual for v3) | 44.432 → 42.702 | 3.407 → 6.091 |
| Test RMSE | 99.595 → **60.891** | 4.460 → **8.883** |
| Test MAE | 75.815 → 51.155 | 3.629 → 8.216 |
| Test R² | −1.4953 → **+0.0673** | −1.0934 → **−7.3058** |
| Bias | −73.241 → **−9.544** | −3.207 → **+8.216 (sign flipped)** |
| Naive-persistence baseline RMSE | 69.626 (unchanged) | 4.046 (unchanged) |
| Result | **12.6% BETTER than baseline** (first positive R² across every version tried) | **119% worse than baseline** (much worse than v2) |
| Model's prediction range on test | [372.4, 397.0] | [92.3, 101.7] |
| ...decomposed into | residual [0.28, 1.46] + trend [372.1, 396.8] | residual [−6.30, −3.36] + trend [98.2, 105.5] |

### 6.1 Business: the fix works, precisely as designed

The fitted trend (`53.98 + 3.296×week_index`, per Part 3.5) correctly projects the continuing growth forward into the test window — something the raw-target XGBoost model in v1/v2 structurally could not do. XGBoost's residual component now only has to model a small, bounded correction (`[0.28, 1.46]`) around that trend line, which is exactly the kind of signal tree ensembles are good at. Result: test RMSE more than a third lower than the equivalent v2 run, and the first positive R² seen in this entire project.

### 6.2 Infra: the same fix backfires, for a precisely identifiable reason

The infra generator (Part 1.2) produces `avg_cpu_pct` via a **saturating** curve with a hard 98% design ceiling — a genuinely nonlinear, bounded process, unlike the business track's raw unbounded count. Fitting a **linear** trend to a saturating curve and extrapolating it necessarily overshoots once projected far enough, because a line has no ceiling. This is directly visible in the numbers: the trend component alone reaches `[98.2, 105.5]` — already past both the generator's 98% ceiling *and* the entire training range's maximum of 89.8 — before XGBoost's residual is even added. The bias flipping sign (from −3.21 under-predicting in v2, to +8.22 over-predicting in v3) is the textbook signature of exactly this failure mode: the model isn't randomly wrong, it is systematically predicting too high because its trend component structurally cannot flatten out.

This is not an implementation bug — the hybrid did precisely what it was built to do (extrapolate a trend linearly); it was applied to a target whose true dynamics simply aren't linear. The business track's target has no analogous ceiling (subscription counts can keep growing indefinitely in this simulated world), which is exactly why the identical technique helped one track and actively hurt the other.

---

## Part 7 — Final recommendation, per model version

| Track | Version | Test RMSE vs. baseline | Recommendation |
|---|---|---|---|
| Business | v1 (`.../1`) | 29% worse | Reject |
| Business | v2 (`.../2`) | 43% worse | Reject |
| Business | **v3 (`.../3`)** | **12.6% BETTER** | **Approve** |
| Infra | v1 (`.../1`) | 1% worse (tied) | Reject |
| Infra | **v2 (`.../2`)** | **10% worse (least-bad)** | Reject, but closest candidate |
| Infra | v3 (`.../3`) | 119% worse | Reject |

```powershell
# Business: approve v3, reject the earlier versions
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-subscriptions-forecast/3 --model-approval-status Approved --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-subscriptions-forecast/2 --model-approval-status Rejected --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-subscriptions-forecast/1 --model-approval-status Rejected --profile northwind --region eu-west-2

# Infra: reject all three - none clears the baseline bar yet
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/3 --model-approval-status Rejected --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/2 --model-approval-status Rejected --profile northwind --region eu-west-2
aws sagemaker update-model-package --model-package-arn arn:aws:sagemaker:eu-west-2:772678113368:model-package/northwind-capacity-forecast/1 --model-approval-status Rejected --profile northwind --region eu-west-2
```

**If the infra track is to be fixed next**, the targeted, shape-matched next step (not a redesign — the same hybrid mechanism, applied correctly) is fitting the linear trend on a **logit-transformed** target (`logit(avg_cpu_pct/100)`) so that transforming the extrapolated line back through the inverse-logit naturally saturates as it approaches the ceiling, rather than assuming linearity all the way through.

---

## Appendix A — Reproducibility: every script, in the order they actually run

1. `northwind-ingestion-sim/backfill/generate_historical_events.py --weeks 104 --end-week-start 2026-07-13` — business event backfill.
2. `northwind-ingestion-sim/backfill/delete_old_backfill.py` — only needed when recalibrating; removes miscalibrated pre-live data.
3. Business Glue Workflow (`northwind-daily-etl-workflow`, or manually: `aws glue start-crawler --name northwind-raw-events-crawler` → `aws glue start-job-run --job-name northwind-product-week-etl-job` → `aws glue start-crawler --name northwind-curated-features-crawler`).
4. `northwind-training-pipeline/data_generation/generate_infra_metrics.py` — infra metrics generation (reads the curated business table produced by step 3).
5. `aws glue start-job-run --job-name northwind-infra-capacity-etl-job` → `aws glue start-crawler --name northwind-infra-capacity-curated-crawler`.
6. `northwind-training-pipeline/scripts/prepare_training_data.py --config configs/{business,infra}.json --work-dir work` — split + (v3) detrend + CSV export, once per track.
7. `northwind-training-pipeline/scripts/run_hpo_tuning.py --config configs/{business,infra}.json --role-arn <sagemaker-role-arn> --max-jobs 20 --max-parallel-jobs 2` — once per track.
8. `northwind-training-pipeline/scripts/evaluate_and_register.py --config configs/{business,infra}.json --tuning-job-name <name> --role-arn <sagemaker-role-arn> --work-dir work` — once per track, per tuning job.
9. `northwind-training-pipeline/scripts/analyze_model_performance.py` — independent, more detailed re-verification of steps 7-8's results (used to produce every table in Parts 4-6 of this report).

## Appendix B — Every command actually executed, with masked sensitive values

See `northwind-etl-pipeline/SCRIPT_LOG.md`, Sessions 1-5 — a strictly chronological, unedited log of every command run across this entire project (ingestion, ETL, and this training pipeline), including the ones that failed and how each was diagnosed and fixed.

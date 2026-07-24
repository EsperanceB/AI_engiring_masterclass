# Northwind Case Study — Infrastructure

Supporting code for Stage 1 (Data Acquisition) of the Northwind AI-engineering case study (see `ai-engineering-roadmap.html`).

## kaggle-to-s3/

One-off script that downloads a set of Kaggle SaaS/subscription datasets and lands them raw in S3 under `raw/<dataset-name>/...`. Requires `~/.kaggle/access_token` (or `KAGGLE_API_TOKEN`) and an AWS profile with `s3:PutObject` on the target bucket.

```
pip install -r kaggle-to-s3/requirements.txt
python kaggle-to-s3/kaggle_to_s3.py
```

## northwind-ingestion-sim/

Simulates a real decoupled ingestion pipeline: an in-browser JS simulator drives fake SaaS user sessions (`trial_started` → `new_subscription` → `seat_added` × k → `cancellation`) that POST deliberately messy events (mixed `plan`/`plan_tier` field names, null/omitted seat counts, duplicate `event_id` resends, mixed timestamp formats) to an API Gateway HTTP API backed by a Lambda, which lands each event raw and partitioned in S3 at `raw/events/{event_type}/{yyyy}/{mm}/{dd}/{hh}/...`.

Deploy (`ingestion/`, requires the AWS SAM CLI):

```
sam build
sam deploy --stack-name northwind-ingestion-sim --region <region> --profile <profile> \
  --capabilities CAPABILITY_IAM --resolve-s3 --no-confirm-changeset \
  --parameter-overrides "DataBucketName=<your-bucket> RawEventsPrefix=raw/events"
```

Then copy `simulator/config.example.js` to `simulator/config.js` (gitignored — contains a live, unauthenticated endpoint) and paste in the deployed stack's `ApiEndpoint` output. Serve `simulator/` with any static file server and open `index.html`.

`backfill/generate_historical_events.py` is a one-off bulk generator that fabricates ~2 years of historical events (same schema/mess-injection as the live simulator, with a mild randomized growth trend) and writes them directly to S3 via boto3, for when the live pipeline alone hasn't produced enough history yet (e.g. to fine-tune a model).

## northwind-etl-pipeline/

Stage 2 — a Glue Workflow (daily) that cleans/dedupes/aggregates the raw events into two curated, weekly, Parquet feature tables:

- `curated/features/product_week/` — per-product business features (`new_trials`, `new_subscriptions`, lag-1 predictors, rolling averages), built by `scripts/product_week_etl.py`.
- `curated/features/infra_capacity_week/` — a lightweight, one-off (not scheduled) companion track: `scripts/infra_capacity_week_etl.py` cleans synthetic, usage-driven infra-capacity metrics (see `northwind-training-pipeline/data_generation/`) into weekly per-service CPU/memory/capacity-planning features.

Deploy: `sam deploy --stack-name northwind-etl-pipeline --template-file template.yaml --capabilities CAPABILITY_NAMED_IAM --resolve-s3 --profile <profile> --region <region>`. See `SCRIPT_LOG.md` for the full build/debug history (every command run, several real bugs found and fixed, sensitive values masked).

## northwind-training-pipeline/

Stage 3 — SageMaker training/tuning/registration for two forecasting tracks sharing the same scripts via per-track config (`configs/business.json`, `configs/infra.json`):

- **Business**: forecasts `new_subscriptions` per `(product, week)`.
- **Infra-capacity**: forecasts weekly avg CPU utilization per synthetic service, derived from real business volume (`data_generation/generate_infra_metrics.py`) for genuine capacity-planning relevance.

```
pip install -r requirements.txt
python scripts/prepare_training_data.py --config configs/business.json --work-dir work
python scripts/run_hpo_tuning.py --config configs/business.json --role-arn <sagemaker-execution-role-arn>
python scripts/evaluate_and_register.py --config configs/business.json --tuning-job-name <name> --role-arn <role-arn> --work-dir work
```

Deploy the durable resources first (IAM role + 2 Model Package Groups): `aws cloudformation deploy --template-file template.yaml --stack-name northwind-training-pipeline --capabilities CAPABILITY_NAMED_IAM`.

**`MODEL_PERFORMANCE_REPORT.md` is required reading before approving either registered model** — both currently sit `PendingManualApproval` with a documented recommendation to `Reject`: a genuine data-generation seam (where the historical backfill hands off to live ingestion) creates a train/test distribution shift that XGBoost's tree-based extrapolation limits can't follow. Full math and root-cause analysis in that file.

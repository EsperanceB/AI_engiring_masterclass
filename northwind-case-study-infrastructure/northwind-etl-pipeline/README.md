# Northwind Stage 2 — Glue ETL Pipeline

Cleans and aggregates the raw simulated events from Stage 1 (`northwind-ingestion-sim`) into weekly per-product curated features.

## Pipeline

Daily at 03:00 UTC (`northwind-daily-etl-workflow`):

1. `northwind-raw-events-crawler` crawls `raw/events/` → single Glue table `raw_events` (event_type as a column, `partition_0..partition_4` from `event_type/yyyy/mm/dd/hh`).
2. `northwind-product-week-etl-job` (PySpark) cleans it — normalizes `plan`/`plan_tier`, parses the 4 mixed timestamp formats into UTC, `dropDuplicates` on `event_id`, fills missing `seats` with 0 — and aggregates to `(product_id, week_start)` grain with `week_of_year`, `is_launch_week`, and a leakage-safe rolling `new_subs_4wk_avg`. Writes partitioned Parquet to `curated/features/product_week/`.
3. `northwind-curated-features-crawler` catalogs the output as `curated_product_week`, queryable in Athena.

## Deploy

```powershell
aws s3 cp scripts\product_week_etl.py s3://aws-glue-assets-<account>-eu-west-2/scripts/product_week_etl.py --profile northwind --region eu-west-2
sam deploy --stack-name northwind-etl-pipeline --template-file template.yaml --region eu-west-2 --profile northwind --capabilities CAPABILITY_NAMED_IAM --resolve-s3
```
Re-run the `aws s3 cp` step whenever `product_week_etl.py` changes — it's a plain S3 object reference in the Job resource, not tracked/packaged by SAM.

## Manual run (without waiting for 03:00 UTC)

```powershell
aws glue start-workflow-run --name northwind-daily-etl-workflow --profile northwind --region eu-west-2
```

See `SCRIPT_LOG.md` for every command run while building/verifying this pipeline.

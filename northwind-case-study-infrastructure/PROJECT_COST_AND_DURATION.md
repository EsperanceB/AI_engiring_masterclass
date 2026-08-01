# Northwind Case Study — Project Cost & Duration

**Scope**: the full case study, start to date — Kaggle-to-S3 ingestion setup, Stage 1 (event-simulation ingestion pipeline), Stage 2 (Glue ETL), Stage 3 (SageMaker training, including the v1/v2/v3 iterations and the multi-algorithm comparison round).

---

## Duration

| | Date |
|---|---|
| Project start (first commit, `AI_engiring_masterclass` repo) | 2026-07-15 |
| S3 bucket (`northwind-case-study-ml-ai-engineering`) created | 2026-07-15 18:30 UTC |
| Report date | 2026-08-01 |
| **Elapsed** | **~17 days** |

---

## AWS cost (account `772678113368`, `northwind` profile)

Pulled directly from AWS Cost Explorer (`aws ce get-cost-and-usage`, `UnblendedCost`, daily granularity, 2026-07-15 → 2026-08-01):

| Date range | UnblendedCost |
|---|---|
| 2026-07-15 → 2026-07-31 (all 17 days) | **~$0.00** (every day reported in the ±1e-9 range — floating-point noise around zero, not a real charge) |

**Total for the project to date: effectively $0.00 billed**, per Cost Explorer.

### Why this is plausible, not a reporting error

- **SageMaker training dominates the account's compute usage, and every job was short-lived and mostly Spot.** Individual training jobs' billable time observed directly in job logs this session ranged from ~38 to ~380 billable seconds each (Managed Spot Training savings of 67–68% on top of that, where Spot was used). Even summed across every HPO tuning round (multiple 20-job Bayesian rounds per track, re-run several times across sessions) plus the single-shot Prophet/SARIMAX/XGBoost jobs, total billable compute is on the order of a few `ml.m5.large` compute-hours — a few dollars at most on-demand, and this account used Spot for nearly all of it.
- **Glue, Lambda, API Gateway, S3, SNS**: all deliberately small-scale for a case study (a handful of Glue job runs against a few hundred rows, low-volume Lambda invocations from the ingestion simulator, S3 storage in the tens of MB). These sit well inside AWS's perpetual Free Tier allowances (1M Lambda requests/month, first 1M S3 API calls, Glue's free crawler/job minutes, etc.).
- **Cost Explorer has a known reporting lag** of up to 24–48 hours for the most recent 1–2 days of activity, so the last day or two shown above may not yet fully reflect very recent usage — but every day with heavy SageMaker activity observed directly in this session (e.g. 2026-07-26 through 2026-07-31, when dozens of training/tuning jobs ran) is already included in the range queried and still shows ~$0.

### Caveat

This is the account's actual billed cost per AWS Cost Explorer, not a manually reconstructed estimate — it was not derived by summing per-job compute time and multiplying by list price. If AWS's own reporting has not yet caught up for the very latest jobs (this session's final SARIMAX/Prophet/HPO reruns), the true total may tick up modestly from $0.00 once that lag clears, but based on the per-job billable-seconds actually observed throughout this project, any such correction should still land in low single-digit dollars, not materially change the picture.

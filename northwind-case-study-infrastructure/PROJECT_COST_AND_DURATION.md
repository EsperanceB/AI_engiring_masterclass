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

The first pass at this report queried `UnblendedCost` alone and found it near-$0.00 for every day of the project. **That was the net-of-credits figure, not the actual usage cost** — this account's bill was covered by AWS credits, which is why nothing was ever charged, but real usage charges were incurred underneath. Cost Explorer's `RECORD_TYPE` dimension separates the two:

| Record type | Amount (2026-07-15 → 2026-08-01) |
|---|---|
| **Usage** (actual resource consumption, list price) | **$57.51** |
| **Credit** (applied against that usage) | **-$57.51** |
| **Net billed** | **$0.00** |

So the project's **real cost was $57.51** — it just never hit an actual bill because credits absorbed all of it.

### Breakdown by service (the $57.51 in usage)

| Service | Cost | Share |
|---|---|---|
| AWS Glue | $36.52 | 63.5% |
| Amazon S3 | $20.34 | 35.4% |
| Amazon SageMaker | $0.71 | 1.2% |
| Amazon API Gateway | $0.018 | <0.1% |
| Amazon Athena | $0.0006 | <0.1% |
| AWS Secrets Manager | $0.00004 | <0.1% |
| **Total** | **$57.51** | 100% |

### Why Glue and S3 dominate, not SageMaker

This is the opposite of what the earlier (incorrect, net-of-credits) version of this report assumed. The actual driver is **Stage 2's daily ETL job**, not Stage 3's training:

- **AWS Glue ($36.52, the largest single line item)**: the `northwind-product-week-etl-job` runs on a daily `SCHEDULED` trigger, provisioned at 8 `G.1X` workers (8 DPUs), and — deliberately, per `INFRASTRUCTURE_DECISIONS.md` §2 — does a **full recompute of the entire event history on every single run**, not an incremental update, because the curated features include rolling 4-week averages that need the full history in scope every time. Across ~17 days of daily runs at 8 DPU-hours or more each, that's the single biggest cost driver in the whole project by a clear margin. This was a deliberate, documented trade-off (correctness of the rolling-window features over compute cost) — not a bug, but it's worth knowing it was also the most expensive individual decision in the pipeline.
- **Amazon S3 ($20.34)**: driven far more by **request volume** than storage — the raw event layer stores each event as its own small JSON object, and that same full-history reprocessing above means the daily Glue job (plus its crawlers) re-lists and re-reads the entire growing `raw/events/` prefix every day, not just storage of a few hundred MB sitting at rest.
- **Amazon SageMaker ($0.71)**: confirms the original report's instinct — genuinely cheap, exactly because training jobs were short-lived and mostly Spot (67-68% savings observed directly in job logs), even after dozens of jobs across four training rounds and the full algorithm-comparison round (XGBoost, Prophet, LightGBM, SARIMAX, scikit-learn × 2 tracks).
- **Everything else** (API Gateway, Athena, Secrets Manager): negligible, consistent with Stage 1's low-volume hourly simulator traffic.

### What this means for future runs

If this pipeline runs unattended for a longer stretch (weeks/months instead of ~17 days) without the teardown already performed, Glue's daily full-recompute job is the cost line that would keep growing — and would grow **faster than linearly**, since each day's full recompute scans a history that's one day larger than the day before. The already-completed teardown (see `INFRASTRUCTURE_DECISIONS.md` §5) removed this exact trigger, which is now the most cost-relevant reason that teardown mattered, more so than Stage 3's training compute.

### Caveat

These are AWS Cost Explorer's own recorded figures (`aws ce get-cost-and-usage`, `UnblendedCost`, grouped by `RECORD_TYPE` and `SERVICE`), not a manually reconstructed estimate from job logs. Cost Explorer can lag up to 24-48 hours for the most recent 1-2 days of activity, so the true total may tick up slightly from $57.51 once very recent usage (this session's teardown-related API calls, negligible in size) fully lands — but the breakdown above already covers every day with heavy pipeline activity.

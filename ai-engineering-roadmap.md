# AI Engineering Mastery Roadmap

An advanced-to-expert path to a job-ready modern AI engineering skillset — anchored on the **Northwind Software** demand-forecasting pipeline and extended into LLMs, RAG, agents, and LLMOps. Built for ~2–3 months of intensive, hands-on work.

Expert Depth
AWS ML Pipeline
LLM / RAG / Agents
MLOps & LLMOps
Portfolio-Ready

## The Northwind Build Lab — Followable Steps & Datasets

Northwind is a fictional company, so there is no single "official" dataset. Two proven ways to build the exact pipeline for real: **(A)** generate the synthetic subscription-event data described in the case with Python/Faker, or **(B)** substitute a public dataset from the same domain — SaaS subscriptions or cloud-infrastructure capacity — reshaped to weekly (events → weekly aggregation → forecast). Each stage below gives the concrete steps and real links. All AWS work fits inside the Free Tier / a few dollars.

### Get the Data start here

Simulate Northwind's events, or drop in a public forecasting dataset

**Goal:** a source of raw, messy, timestamped events (subscriptions, trials, seats) plus marketing/web/calendar context — the inputs to a weekly per-product forecast.

1. **Path A — Generate it (closest to the case):** write a Python script with `Faker` to emit hourly JSON events (`new_subscription`, `trial_started`, `seat_added`, `cancellation`) for 3 products across ~2 years, plus CSV billing, marketing spend, and a hand-kept product-calendar sheet. Deliberately inject the mess the case describes: mixed field names (`plan`/`plan_tier`), duplicate `event_id`s, mixed timezones, null seat counts.
2. **Path B — Public substitute (matches the domain):** pick a dataset from Northwind's actual world — SaaS subscriptions or infrastructure capacity — and roll it up to weekly. **KKBox Churn** is the closest: real subscription transactions + daily user-activity logs (map to signups/usage events). **Telco Customer Churn** is a simpler subscription-tier/billing starter. **Web Traffic Forecasting** supplies the web-intent/traffic signal. And the **Azure Public Dataset** (VM CPU/memory traces) is a true cloud-capacity forecasting set — the exact problem Northwind's infrastructure team has.
3. Land whichever you choose exactly as it arrives into your `raw/` zone — never edit the originals.

[Faker (synthetic events)](https://faker.readthedocs.io/)
[Kaggle: KKBox Subscriptions](https://www.kaggle.com/c/kkbox-churn-prediction-challenge)
[Kaggle: Telco Churn](https://www.kaggle.com/datasets/blastchar/telco-customer-churn)
[Kaggle: Web Traffic Forecasting](https://www.kaggle.com/c/web-traffic-time-series-forecasting)
[Azure VM Traces (infra capacity)](https://github.com/Azure/AzurePublicDataset)
[Google Cluster Traces](https://github.com/google/cluster-data)
[AWS Registry of Open Data](https://registry.opendata.aws/)

### Stage 1 — Data Acquisition (Amazon S3)

boto3 · Lambda · date-partitioned data lake

**Goal:** all sources landed raw into one partitioned S3 lake, automatically. → Maps to Roadmap Phase 1.

1. Create a Free-Tier AWS account; create bucket `northwind-ml` (`aws s3 mb s3://northwind-ml --region us-east-1`).
2. Design keys with date/hour partitions: `raw/usage/2026/07/01/14/events.json`. Build the `raw/ → clean/ → curated/` zone layout.
3. Upload with `boto3` `s3.upload_file(...)`; verify partitions land correctly.
4. Automate: a scheduled `Lambda` lands each hour's export; another pulls billing nightly, another calls a web-analytics API each morning.
5. Add a check that alerts on a missing partition (a failed ingestion gap).

[AWS Free Tier](https://aws.amazon.com/free/)
[boto3 S3 reference](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/s3.html)
[Scheduling Lambda (EventBridge)](https://docs.aws.amazon.com/lambda/latest/dg/services-cloudwatchevents.html)
[S3 prefixes & partitioning](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-prefixes.html)

### Stage 2 — ETL & Feature Engineering (AWS Glue)

Glue Crawler · Data Catalog · PySpark · Athena · Parquet

**Goal:** clean, join, aggregate to one row per (product, week) with engineered features, written as partitioned Parquet to `curated/`. → Roadmap Phase 2.

1. Run a `Glue Crawler` over `raw/usage/` to infer schema + partitions into the Data Catalog; confirm with an `Athena` query.
2. Write a Glue **PySpark** job: rename fields, `dropDuplicates(["event_id"])`, convert timestamps to UTC, `fillna({"seats":0})`.
3. Aggregate to `(product_id, week)`; left-join marketing spend, web traffic, product-calendar flags.
4. Engineer features: `week_of_year`, `is_holiday_week`, `is_launch_week`, `trial_signups_last_week`, and a leakage-safe rolling `new_subs_4wk_avg` via `Window.rowsBetween(-4,-1)`.
5. Write Parquet partitioned by week to `s3://northwind-ml/curated/features/`. Unit-test the transforms on a 10-row synthetic input.

[Glue Crawlers](https://docs.aws.amazon.com/glue/latest/dg/add-crawler.html)
[Glue PySpark (Python) docs](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-python.html)
[PySpark Window functions](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/window.html)
[Amazon Athena](https://docs.aws.amazon.com/athena/latest/ug/what-is.html)
[Apache Parquet](https://parquet.apache.org/docs/)

### Stage 3 — Training, Tuning & Tracking (SageMaker + XGBoost)

time split · training job · Bayesian HPO · Experiments · Model Registry

**Goal:** a validated, versioned model artifact in S3, with an honest test score. → Roadmap Phase 3.

1. **Chronological** split (train earliest / validate next / test most-recent weeks) — never random.
2. Launch a training job with the built-in XGBoost container (`image_uris.retrieve("xgboost", region, "1.7-1")`); objective `reg:squarederror`.
3. Run `HyperparameterTuner` (Bayesian) over `max_depth`/`num_round` against `validation:rmse`; add Spot + checkpointing to cut cost.
4. Log every run to **SageMaker Experiments** (or MLflow); register the winner in the **Model Registry** with an approval gate.
5. Evaluate the winner **once** on the locked test set; run a backtest vs historical weeks for stakeholders.

[SageMaker XGBoost](https://docs.aws.amazon.com/sagemaker/latest/dg/xgboost.html)
[Example: XGBoost regression notebook](https://github.com/aws/amazon-sagemaker-examples/blob/main/introduction_to_amazon_algorithms/xgboost_abalone/xgboost_abalone.ipynb)
[Automatic Model Tuning (HPO)](https://docs.aws.amazon.com/sagemaker/latest/dg/automatic-model-tuning.html)
[SageMaker Python SDK docs](https://sagemaker.readthedocs.io/)
[SageMaker Experiments](https://docs.aws.amazon.com/sagemaker/latest/dg/experiments.html)

### Stage 4 — Deployment (SageMaker Endpoints)

real-time endpoint · autoscaling · blue/green · containers

**Goal:** the artifact becomes a live HTTPS endpoint the business can query. → Roadmap Phase 4.

1. Deploy the registered model to a real-time endpoint; POST next week's features, get a predicted subscription count back.
2. Compare real-time vs batch-transform vs async; add an autoscaling policy and right-size the instance.
3. Practise a blue/green (or canary) model swap with zero downtime; measure p95/p99 latency under load.

[Deploy models on SageMaker](https://docs.aws.amazon.com/sagemaker/latest/dg/deploy-model.html)
[Endpoint autoscaling](https://docs.aws.amazon.com/sagemaker/latest/dg/endpoint-auto-scaling.html)
[Blue/green & canary (deployment guardrails)](https://docs.aws.amazon.com/sagemaker/latest/dg/deployment-guardrails.html)
[Sample: host inference as an API](https://github.com/aws-samples/amazon-sagemaker-xgboost-regression-model-hosting-on-aws-app-runner)

### Stage 5 — Monitoring & the Retraining Loop (Model Monitor)

data drift · model quality · CloudWatch/SNS · auto-retrain

**Goal:** the system watches itself and heals — drift triggers a fresh run from ETL forward. → Roadmap Phase 5.

1. Capture a training-time baseline; enable Model Monitor for data-quality and model-quality drift.
2. Wire CloudWatch alarms → SNS alerts when drift crosses a threshold.
3. Orchestrate weekly retraining (EventBridge → Step Functions or SageMaker Pipelines) with a quality gate before promotion.

[SageMaker Model Monitor](https://docs.aws.amazon.com/sagemaker/latest/dg/model-monitor.html)
[Sample: monitor + Lambda/SNS alerting](https://github.com/aws-samples/amazon-sagemaker-xgboost-regression-model-monitor-and-alerting)
[SageMaker Pipelines](https://docs.aws.amazon.com/sagemaker/latest/dg/pipelines.html)
[AWS Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/welcome.html)

### Capstone Extension — The Forecast Copilot (RAG + Agent)

LLM API · embeddings · vector DB · agent · evals

**Goal:** a GenAI layer over the pipeline so each team asks natural-language questions and gets grounded, actioned answers. → Roadmap Phases 7–12.

1. Index the curated features + weekly prediction docs + a product wiki into a vector store; build a RAG service with a reranker and a Ragas eval harness.
2. Wrap it in an agent (tool-calling) that can query the live SageMaker endpoint and draft the weekly digest per team; expose a tool via an MCP server.
3. Add tracing/evals (Langfuse) and guardrails; report quality, cost, and latency.

[Anthropic / Claude API docs](https://docs.claude.com/)
[Hugging Face Datasets (corpora)](https://huggingface.co/datasets)
[pgvector (vector store)](https://github.com/pgvector/pgvector)
[Ragas (RAG evals)](https://docs.ragas.io/)
[Langfuse (LLM observability)](https://langfuse.com/docs)
[Model Context Protocol (MCP)](https://modelcontextprotocol.io/)

### Quick Reference — Datasets & Core Docs

everything linked above, in one table

| Resource | Use it for | Link |
| --- | --- | --- |
| KKBox Subscriptions (Kaggle) | Real subscription transactions + daily user logs — closest to signups/usage | [open](https://www.kaggle.com/c/kkbox-churn-prediction-challenge) |
| Telco Customer Churn (Kaggle) | Simple subscription-tier / billing starter | [open](https://www.kaggle.com/datasets/blastchar/telco-customer-churn) |
| Web Traffic Forecasting (Kaggle) | Web-intent / traffic signal for feature joins | [open](https://www.kaggle.com/c/web-traffic-time-series-forecasting) |
| Azure Public Dataset (VM traces) | True cloud-capacity forecasting — the infra team's exact problem | [open](https://github.com/Azure/AzurePublicDataset) |
| Faker | Generate Northwind-style synthetic events | [open](https://faker.readthedocs.io/) |
| AWS Registry of Open Data | Large public datasets already in S3 | [open](https://registry.opendata.aws/) |
| amazon-sagemaker-examples | Official end-to-end notebooks (train/deploy/monitor) | [open](https://github.com/aws/amazon-sagemaker-examples) |
| Monitor + alerting sample | XGBoost regression + Model Monitor + SNS | [open](https://github.com/aws-samples/amazon-sagemaker-xgboost-regression-model-monitor-and-alerting) |
| boto3 · Glue · SageMaker SDK | The three APIs the case is written in | [boto3](https://boto3.amazonaws.com/v1/documentation/api/latest/index.html) · [Glue](https://docs.aws.amazon.com/glue/) · [SageMaker](https://sagemaker.readthedocs.io/) |
| AWS Free Tier | Run the whole pipeline for ~$0–few dollars | [open](https://aws.amazon.com/free/) |

Tip: keep the synthetic-data generator in your repo — reviewers love that you can reproduce the entire dataset from scratch, and it demonstrates the "raw is sacred / reproducible" principle the case stresses.

Northwind case study covers Phases 0–5 directly (S3 → Glue → SageMaker → deploy → monitor). Phases 6–11 extend it into the full 2026 AI engineering role. Tick items as you complete them — your CV bullet is the completed build task, not the concept.

## Roadmap Phases

### Phase 0 — The Systems Mindset & Problem Framing

What separates an ML engineer from a notebook hobbyist

**Anchor:** Northwind Part 0: Amara reframes 'a prediction' as 'a system'. The soul of the role — a repeatable, self-watching pipeline, not a script.

#### Problem framing & ML suitability

**Objective:** Decide when ML is the right tool and define the target honestly.

- Frame a vague business pain as an ML problem (target, unit of prediction, decision it drives) _(skill)_
- Judge ML suitability: historical data, numeric/labelable outcome, buried multi-signal _(skill)_
- Distinguish ML experimentation (notebook) from ML engineering (pipeline) _(skill)_
- Write a one-page problem brief for a forecasting/scoring problem of your own _(build)_

#### The five stages of every production ML system

**Objective:** Internalise the map every pipeline fills in.

- Acquisition → Storage/Prep → Training → Deployment → Monitoring: explain what breaks without each _(skill)_
- Name the four system properties: reproducibility, automation, observability, recoverability _(skill)_
- Sketch a target architecture diagram for a system you'll build end-to-end _(build)_
- Articulate the serverless principle: data persists, compute is ephemeral _(expert)_

### Phase 1 — Data Acquisition & the S3 Data Lake

Get scattered data into one controlled, durable store

**Anchor:** Northwind Ch1: Amara's scavenger hunt maps 5 sources into a 3-zone S3 lake (raw/clean/curated), date-partitioned, ingested automatically by Lambda.

#### Object storage & data-lake design

**Objective:** Design S3 as a source-of-truth lake.

- S3 vocabulary: bucket, object, key, prefix; keys-are-not-folders _(skill)_
- Design raw → clean → curated zones and justify each _(skill)_
- Date/hour partition key design so downstream jobs scan only relevant prefixes _(skill)_
- 'Raw is sacred': never overwrite; always transform into copies _(expert)_

#### Programmatic ingestion

**Objective:** Automate landing raw data with zero human effort.

- Create a bucket and upload partitioned objects with boto3 _(build)_
- Build a scheduled Lambda that lands hourly/nightly exports into the raw zone _(build)_
- Add alerting on missing partitions (detect a failed ingestion gap) _(expert)_
- Ingest from a real API + a CSV export + a JSON event stream into one lake _(build)_

#### Storage/compute separation

**Objective:** Understand why this makes the modern stack elastic.

- Explain how Glue & SageMaker read the same S3 data without a running server _(skill)_
- S3 storage classes + lifecycle policies (Glacier for aged raw data) _(expert)_

### Phase 2 — ETL & Feature Engineering at Scale (Glue / Spark)

Where models are won and lost — 70–80% of the real work

**Anchor:** Northwind Ch2–3: A Glue Crawler catalogs schema-on-read; a PySpark ETL job cleans, joins, aggregates to one row per (product, week), engineers 12 features, writes partitioned Parquet.

#### Cataloging & schema-on-read

**Objective:** Make the lake queryable without moving data.

- Run a Glue Crawler to infer schema + partitions into the Data Catalog _(build)_
- Schema-on-read vs schema-on-write; why the lake wins for messy event data _(skill)_
- Query the catalog directly with Athena to validate landing _(build)_

#### Serverless Spark ETL

**Objective:** Clean and reshape at any scale.

- PySpark: rename fields, dedupe on event_id, UTC-normalise timestamps, fill nulls _(build)_
- Aggregate events → (entity, week) grain; left-join marketing/web/calendar context _(build)_
- Window functions for rolling metrics (4-week average) without leakage _(expert)_
- Write partitioned Parquet to the curated zone; explain columnar cost/speed win _(build)_
- Scale a Glue job via NumberOfWorkers — same code, more compute _(skill)_

#### Feature engineering as core ML work

**Objective:** Treat every feature as a documented hypothesis.

- Engineer seasonality, lag, momentum, intent, and event-flag features _(skill)_
- Prevent data leakage: never use current/future info in a feature _(expert)_
- Handle schema drift: detect a new field before it silently corrupts predictions _(expert)_
- Unit-test ETL logic on a 10-row synthetic dataset (dedupe, tz, rolling avg) _(build)_

### Phase 3 — Model Training, Tuning & Experiment Tracking

From clean features to a validated, versioned artifact

**Anchor:** Northwind Ch4: Time-based split → SageMaker XGBoost training job → Bayesian HPO on validation RMSE → evaluate once on the locked test set (9% error) → artifact in S3.

#### Honest evaluation design

**Objective:** Split data so the score survives production.

- Chronological train/validation/test split for time-series (never random) _(expert)_
- Why a random split leaks the future and inflates the score _(skill)_
- Use the test set exactly once; validation for tuning only _(skill)_
- Choose the right metric (RMSE/MAE/MAPE) and a backtest for stakeholders _(build)_

#### Managed training & tuning

**Objective:** Run ephemeral, auto-tuned training jobs.

- Launch a SageMaker training job with the built-in XGBoost container _(build)_
- Automatic Model Tuning (Bayesian HPO) over hyperparameter ranges _(build)_
- Spot instances + checkpointing to cut training cost 60–90% _(expert)_
- When to reach for DeepAR / neural sequence models vs XGBoost _(skill)_

#### Experiment tracking & registry

**Objective:** Turn tuning from guesswork into auditable engineering.

- Track every run's params + metrics (SageMaker Experiments / MLflow) _(build)_
- Model lineage: which data + code + params produced which artifact _(expert)_
- Register a model version with an approval gate before deploy _(build)_

### Phase 4 — Deployment & Real-Time Serving

A model in S3 is just a file until the business can query it

**Anchor:** Northwind Part 5 (preview): SageMaker wraps the artifact in a live HTTPS endpoint. Extend this into the full modern serving toolkit.

#### Endpoint patterns

**Objective:** Serve predictions the way the workload demands.

- Deploy a real-time SageMaker endpoint from a registered model _(build)_
- Choose real-time vs batch transform vs async vs serverless inference _(skill)_
- Autoscaling policies; right-size instances to control the 24/7 cost _(expert)_
- Blue/green + canary deployments for zero-downtime model swaps _(expert)_

#### Containers & high-performance serving

**Objective:** Own the serving layer beyond managed defaults.

- Package a model/service in Docker; bring-your-own-container to SageMaker _(build)_
- Serve with Triton Inference Server; understand batching & GPU utilisation _(skill)_
- Serve LLMs with vLLM (paged attention, continuous batching) _(expert)_
- Measure and tune p50/p95/p99 latency and throughput under load _(expert)_

### Phase 5 — Monitoring, Drift & the Self-Healing Loop

Find out before the CEO does

**Anchor:** Northwind Part 6 (preview): SageMaker Model Monitor watches data drift & model quality; CloudWatch alarms fire; drift triggers automatic retraining from the ETL step forward.

#### Drift detection

**Objective:** Detect when the world moves away from training data.

- Data-quality monitoring: incoming feature distributions vs training baseline _(skill)_
- Model-quality monitoring: compare predictions to ground truth as it arrives _(skill)_
- Configure Model Monitor + CloudWatch alarms + SNS alerting _(build)_

#### Reliability & the retraining loop

**Objective:** Make the system heal itself.

- Define SLOs, dashboards, and structured logging for every stage _(expert)_
- Wire drift threshold → automatic retraining pipeline (close the loop) _(expert)_
- Quality gate: block promotion if test RMSE exceeds threshold _(build)_

### Phase 6 — MLOps: Orchestration, CI/CD, IaC & Security

A pipeline that runs reliably for years is a system, not a script

**Anchor:** Northwind Part 7 (preview): EventBridge + Step Functions vs SageMaker Pipelines vs Airflow (MWAA); IAM least-privilege; cost management; CI/CD for ML.

#### Orchestration

**Objective:** Chain stages with dependencies, retries, and alerts.

- Schedule + chain jobs with EventBridge → Step Functions (retries, SNS) _(build)_
- SageMaker Pipelines with lineage + Model Registry approval gates _(build)_
- Airflow / MWAA DAGs for multi-pipeline shared infrastructure _(skill)_

#### Infrastructure as code & CI/CD

**Objective:** Make the whole platform reproducible.

- Provision the pipeline with Terraform or AWS CDK _(build)_
- CI/CD for ML: test → build container → deploy on git push (GitHub Actions) _(build)_
- Kubernetes fundamentals for portable model serving (EKS) _(skill)_

#### Security & cost

**Objective:** Structural decisions, not afterthoughts.

- IAM roles & least-privilege scoping per service (contain blast radius) _(expert)_
- Cost model per service; spot, right-sizing, lifecycle, Parquet, HPO limits _(expert)_

### Phase 7 — LLM Foundations & Production Prompting

The layer that makes 'AI engineer' the #1 fastest-growing role

**Anchor:** Extension beyond Northwind: the same engineering discipline (systems, evals, monitoring) now applied to generative models.

#### How LLMs work (enough to engineer them)

**Objective:** Build accurate mental models.

- Transformers, tokenization, context windows, temperature/top-p, sampling _(skill)_
- Cost & latency mechanics: tokens in/out, streaming, context caching _(skill)_
- Model selection across providers (Anthropic, OpenAI, Bedrock, open models) _(skill)_

#### Prompting as a software contract

**Objective:** Treat prompts as versioned, testable code.

- Structured system prompts, few-shot, role/format contracts _(skill)_
- Structured outputs: JSON schema / tool-call formatting, validation & retries _(build)_
- Prompt versioning + regression tests (a prompt change is a code change) _(expert)_
- Call an LLM API from a service with streaming, retries, and cost logging _(build)_

### Phase 8 — Retrieval-Augmented Generation (RAG)

Still the most-deployed LLM pattern in production

**Anchor:** Extension: put Northwind's forecasts + docs behind a retrieval layer so stakeholders can ask questions in natural language.

#### Retrieval pipeline

**Objective:** Build a production-grade (not toy) RAG stack.

- Embeddings: choose a model (text-embedding-3-large, bge, Cohere) & dims _(skill)_
- Chunking done right: semantic/hierarchical, not naive fixed-size _(expert)_
- Vector store: pgvector / Qdrant / Weaviate / Pinecone tradeoffs _(build)_
- Hybrid search (dense + BM25) + a reranker for the top results _(expert)_

#### Generation & evaluation

**Objective:** Measure quality — the #1 reason RAG fails is skipping evals.

- Grounded generation with citations; handle 'I don't know' _(build)_
- RAG eval harness: Ragas / DeepEval / TruLens (faithfulness, relevance) _(expert)_
- Caching + cost control for high-QPS retrieval _(skill)_
- Build an end-to-end RAG service over your own document corpus _(build)_

### Phase 9 — Agents, Tool Use & the Model Context Protocol

The fastest-growing 2026 specialization

**Anchor:** Extension: an agent that queries the SageMaker endpoint, pulls curated features, and drafts the weekly forecast digest for each team.

#### Tool use & orchestration

**Objective:** Give models reliable access to systems.

- Function/tool calling: schemas, execution loop, error handling _(build)_
- Orchestrate multi-step agents with LangGraph or CrewAI _(build)_
- Agent memory, planning, and reflection patterns _(skill)_
- Multi-agent designs and when NOT to use them (complexity cost) _(expert)_

#### MCP & safety

**Objective:** Connect agents to tools the enterprise-standard way.

- Build an MCP server exposing a tool/data source to any agent _(expert)_
- Guardrails: input/output validation, permissioning, sandboxing tool calls _(expert)_
- Ship an agent that takes a real multi-step action safely _(build)_

### Phase 10 — Fine-tuning & Model Adaptation

Try RAG + prompting first — but know how to fine-tune when it's not enough

**Anchor:** Extension: distil a smaller, cheaper model for a narrow Northwind classification/routing task where RAG is overkill.

#### When and how

**Objective:** Put volatile knowledge in retrieval; bake stable behaviour in.

- RAG vs fine-tuning decision framework (hybrid is the 2026 default) _(expert)_
- PEFT: LoRA / QLoRA (4-bit base + adapters) as the cost-effective default _(build)_
- Preference tuning: DPO / RLHF for behaviour alignment _(skill)_
- Distillation to a smaller, cheaper, faster model for a narrow task _(expert)_

#### Data & evaluation discipline

**Objective:** Data quality beats data quantity.

- Curate a high-quality instruction dataset (1k curated > 100k noisy) _(build)_
- Build the eval harness BEFORE training; benchmark before/after _(expert)_
- Fine-tune a model with LoRA/QLoRA and prove it beats the base on your eval _(build)_

### Phase 11 — LLMOps: Evaluation, Observability & Safety

Eval literacy is the single biggest signal of real LLM experience

**Anchor:** Extension: apply Northwind's monitoring discipline to generative systems — trace, evaluate, and guard every LLM call in production.

#### Evaluation & observability

**Objective:** If you can't measure it, you can't ship it.

- Design LLM evals: golden datasets, LLM-as-judge, human review, rubrics _(expert)_
- Tracing & observability with LangSmith / Langfuse (spans, cost, latency) _(build)_
- Regression-test prompts & chains in CI before deploy _(expert)_
- Track quality, cost, and latency dashboards for a live LLM feature _(build)_

#### Safety, reliability & optimization

**Objective:** Make GenAI safe and affordable at scale.

- Red-teaming, jailbreak resistance, PII handling, content guardrails _(expert)_
- Hallucination mitigation: grounding, verification, confidence signals _(skill)_
- Cost/latency optimization: routing, caching, smaller models, batching _(expert)_

### Phase 12 — Capstone, Portfolio & Interview Readiness

Extend Northwind into a full modern AI product

**Anchor:** Capstone: the classic Northwind forecasting pipeline PLUS a GenAI 'forecast copilot' — a RAG+agent layer that lets each team ask the system questions and get grounded, actioned answers.

#### Capstone build

**Objective:** One end-to-end system that proves every skill.

- Ship the full pipeline: ingest → ETL → train → deploy → monitor → retrain _(build)_
- Add a RAG + agent 'forecast copilot' over the curated data & predictions _(build)_
- Instrument everything: experiment tracking, evals, dashboards, cost report _(build)_
- Infrastructure-as-code + CI/CD so a reviewer can reproduce it _(expert)_

#### Portfolio & interviews

**Objective:** Convert skills into offers.

- Write it up: architecture diagram, README, design decisions & tradeoffs _(build)_
- Practice ML system design interviews (design a pipeline / RAG / agent live) _(expert)_
- Prepare coding + LLM-eval + MLOps behavioural stories from the capstone _(skill)_
- Publish the repo/blog; CV bullets map 1:1 to completed build tasks _(build)_

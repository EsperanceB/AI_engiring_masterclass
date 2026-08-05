# Northwind Case Study — Infrastructure Decisions

Every infrastructure choice made across the project, why it matters, and what the realistic alternatives were. Organized by stage, in the order the pipeline actually runs: data acquisition → Stage 1 ingestion → Stage 2 ETL → Stage 3 training → cross-cutting choices → teardown.

---

## 0. Data acquisition (Kaggle → S3)

### Choice: boto3 direct upload, no intermediate service
Kaggle CSVs are downloaded once and pushed straight to S3 via `boto3.client("s3").upload_file(...)` from a local script — no Lambda, no Glue, no Transfer Family involved for this one-time load.

**Why it matters**: this is a single, one-off bulk load of a static dataset (not a recurring feed) — the lightest possible mechanism is also the correct one. Adding infrastructure here would be pure overhead with no operational benefit.

**Alternatives considered**: AWS DataSync (built for large recurring transfers, wrong tool for a single CSV drop), a Lambda triggered from an S3 pre-signed upload (adds a moving part for zero benefit on a one-time job), AWS Transfer Family (SFTP — solves a problem this project doesn't have).

### Choice: a single S3 bucket (`northwind-case-study-ml-ai-engineering`), prefix-partitioned by stage
Every stage's data lives in the same bucket under distinct prefixes: `raw/events/`, `raw/infra_metrics/`, `curated/features/`, `training/`, `models/`.

**Why it matters**: IAM policies scope permissions by **prefix**, not by bucket, so a single bucket with disciplined prefixing gives every stage's execution role least-privilege access without needing a new bucket (and new bucket policy, and new cross-service permissions) every time a stage is added. It also means one lifecycle/versioning/encryption configuration to reason about, and the data lineage (raw → curated → training → models) is visible in the key structure itself.

**Alternatives considered**: one bucket per stage (`northwind-raw`, `northwind-curated`, `northwind-models`, …) — cleaner-looking IAM ARNs, but four buckets to secure, tag, and eventually tear down instead of one, for a project this size that's pure ceremony. A data lake table format (Iceberg/Delta/Hudi) was never in scope — this project's curated data is small, slow-changing, weekly-aggregated features, not a use case that needs transactional table semantics.

---

## 1. Stage 1 — Ingestion simulation (This choice was deliberate to simulate real data ingestion)

### Choice: API Gateway HTTP API + Lambda for the ingest endpoint
`POST /events` is an `AWS::Serverless::HttpApi` (API Gateway v2) in front of a single Lambda (`IngestEventFunction`) that validates the JSON body and writes it to S3.

**Why it matters**: HTTP APIs (v2) are cheaper and lower-latency than REST APIs (v1) for a simple proxy-to-Lambda pattern with no need for API keys, usage plans, or request/response transformation — and this endpoint needs none of that. Serverless (API Gateway + Lambda) means zero idle cost between simulated events and zero servers to patch.

**Alternatives considered**: 
**REST API (v1)** — more features (usage plans, API keys, WAF integration) this project never needed, at higher cost per request.

**Application Load Balancer + Fargate/EC2** — makes sense for sustained high-throughput ingestion; wrong shape for a bursty, low-volume simulator. 

**Kinesis Data Streams + Firehose** — the textbook "real" event-ingestion pattern (buffered, replayable, scales to very high throughput) — genuinely a stronger choice if this were a production system, but it's a second stateful service to run and pay for continuously; for a hobby-scale simulator that fires a few dozen events an hour, direct Lambda→S3 gets the same downstream data shape with far less infrastructure. 

**Direct client-to-S3 pre-signed URLs** — would remove the Lambda entirely, but then there's no server-side validation, sanitization, or control over the key layout, and CORS/security gets harder, not easier.

### Choice: two separate simulator implementations — in-browser JS + a headless Lambda
An in-browser JavaScript simulator (for live, watchable demoing) and a completely separate Python port of the same logic running as a scheduled Lambda (`SimulatorRunnerFunction`), so realistic traffic keeps arriving even with no browser tab open.

**Why it matters**: the two have different jobs. The browser version is for a human to *watch* traffic happen in real time (slower, human-paced delays). The Lambda version exists purely to keep the data pipeline fed continuously and unattended — the whole point of Stage 2/3 needing a growing history of weekly aggregates. Running one codebase for both would force a compromise between "pleasant to watch" and "fast enough to finish inside a Lambda timeout," which is why the Lambda version's delay means were deliberately tightened (documented directly in its source) rather than reusing the browser's timing constants.

**Alternatives considered**: a single shared implementation (rejected for the timing-mismatch reason above). An EC2/Fargate-based long-running simulator process — no benefit here since the workload is inherently bursty (fire N sessions, finish, wait for the next hour), which is exactly Lambda's pricing model working in this project's favor rather than against it. A dedicated load-testing tool (Locust, k6) — built for sustained load-testing traffic patterns, not for producing semantically realistic, messy business events (mixed timestamp formats, dropped fields, duplicate sends) that this simulator specifically injects.

### Choice: EventBridge Scheduled Rules (`cron(...)`) to trigger the simulator and the partition checker hourly
`SimulatorRunnerFunctionHourlyRun` fires at `:00` every hour; `PartitionCheckerFunctionHourlyCheck` fires 10 minutes later at `:10`, checking that the `:00` run's data actually landed.

**Why it matters**: this is the simplest possible "run this on a schedule" primitive AWS offers — no state machine, no external scheduler process, and it's declared directly in the SAM template as an `Events: Schedule` block on the function itself, so the schedule and the function it triggers live in the same file. The 10-minute offset between the two rules is deliberate: it gives the simulator's Lambda invocation (plus the API Gateway round trips it makes) a real window to finish and land data in S3 before the checker looks for it, rather than racing it.

**Alternatives considered**: 

**AWS Step Functions** with a scheduled state machine — the right tool once the orchestration has branching, retries-with-backoff, or multiple dependent steps; this pipeline is "run one Lambda, then run another Lambda ten minutes later," which doesn't need a state machine to express. 

**Self-managed cron** on an EC2 instance — reintroduces a server to patch and pay for continuously, for a job that runs for seconds once an hour. 

**Managed Airflow (MWAA)** — genuinely powerful for complex multi-stage DAGs with cross-service dependencies, but it's a persistent, non-trivial-cost service (a standing environment, not a per-invocation charge) that would dominate this project's entire AWS bill for a scheduling need this simple.

### Choice: SNS topic + email subscription + a single CloudWatch Alarm for missing-partition alerting
`PartitionCheckerFunction` publishes a custom CloudWatch metric (`Northwind/Ingestion:PartitionPresent`, 0 or 1) every hour; a `LessThanThreshold` alarm with `TreatMissingData: breaching` watches it and notifies an SNS topic, which emails a subscriber.

**Why it matters**: this is a genuine "detect a failed ingestion gap" mechanism, not just a log line — `TreatMissingData: breaching` is the specific detail that makes it actually reliable: if the *checker itself* fails to run or publish (not just "the data is missing"), the alarm still fires, because a "no data point at all" state is treated as a failure rather than silently ignored (CloudWatch's default `TreatMissingData: missing` would NOT alert in that scenario — an easy, common gap to leave in an alerting setup).

**Alternatives considered**: 

**S3 Event Notifications** (fire on every `PutObject`) — tells you an object arrived, not that the *expected* hourly partition arrived; doesn't detect absence, only presence, so it can't catch a missed hour. 

**Direct Lambda→SES email** — cuts out SNS, but then there's no separate, reusable notification fan-out point if a second subscriber (Slack, PagerDuty) is ever added; SNS costs nothing extra to keep that door open. 

**AWS Chatbot → Slack** — nicer UX for a team, unnecessary for a single-recipient case study.

### Choice: raw event S3 key layout — `raw/events/{event_type}/{yyyy}/{mm}/{dd}/{hh}/{event_id}-{suffix}.json`
Partitioned by event type first, then by arrival time (server-side, not the client-supplied timestamp).

**Why it matters**: partitioning by **arrival time**, not the event's own (deliberately messy, multi-format) `timestamp` field, is what makes the partition-presence check in the previous section actually meaningful — "did the :00 run's data land" is a question about when S3 received it, not about what a possibly-malformed client timestamp claims. Partitioning by event type first (rather than date first) matches how the Stage 2 crawler and ETL job consume the data — filtering to one event type at a time.

**Alternatives considered**: date-first partitioning (`yyyy/mm/dd/hh/{event_type}/...`) — equally valid for Athena-style partition pruning, but doesn't match this project's access pattern as directly. A single flat prefix with no partitioning — would work at this data volume, but defeats partition-presence monitoring entirely and would force a full-prefix S3 list to find "did anything from the last hour arrive," which gets slower as history grows.

### Choice: per-Lambda least-privilege IAM (SAM's inline `Policies:` blocks)
`IngestEventFunction` can only `s3:PutObject` under `raw/events/*`. `PartitionCheckerFunction` can only `s3:ListBucket` (scoped by prefix condition) and `cloudwatch:PutMetricData`. Neither can read, delete, or touch any other prefix.

**Why it matters**: this is the standard "each Lambda gets exactly the permissions its own code needs, nothing more" discipline — if the ingest function were ever compromised or had a bug, the blast radius is "can write JSON files into one S3 prefix," not "can read/delete anything in the account."

**Alternatives considered**: a single shared execution role for all three Lambdas (attractive for less IAM boilerplate) — rejected because it would give the ingest-facing function (the one exposed to the public internet via API Gateway, i.e. the highest-risk one) permissions it structurally doesn't need, purely for convenience.

---

## 2. Stage 2 — Glue ETL

### Choice: AWS Glue (Crawlers + Jobs + Workflow + Triggers) over EMR, Athena CTAS, or Lambda-based ETL
Two Glue Jobs (`ProductWeekEtlJob`, `InfraCapacityEtlJob`) run Spark transforms; two Glue Crawlers maintain the Data Catalog; a Glue Workflow chains crawl → ETL → re-crawl for the business track.

**Why it matters**: Glue is *serverless* Spark — no cluster to provision, size, or keep warm between daily runs, and jobs are billed per DPU-second only while actually running. For a daily batch job that processes a modest, slowly-growing dataset (hundreds of thousands of small JSON events, aggregated to a few hundred weekly feature rows), that "pay only while running" property is exactly right.

**Alternatives considered**: 

**EMR** — the same Spark engine, but you own cluster lifecycle (bootstrap time, instance sizing, idle-cluster cost if not torn down promptly) for a workload that doesn't need EMR's extra control (custom bootstrap actions, non-Spark frameworks, very large persistent clusters). 

**Athena CTAS/INSERT INTO queries** — genuinely viable for this data's actual complexity (it's not deeply nested or requiring iterative joins) and would have been cheaper still since there'd be no Spark startup overhead at all; the trade-off is losing Python-level control over the trickier parts of this specific transform (rolling 4-week averages, per-entity lag features, launch-week flags) that are far more natural to express in a DataFrame/Window-function API than in pure SQL window functions re-derived from scratch. 

**Lambda-based ETL** — fine at small scale, but 15-minute max Lambda timeout and no native distributed-Spark semantics make it the wrong tool once the transform involves grouped rolling-window computations across the full history (which this one deliberately does — see the job-bookmark decision below).

### Choice: Glue Crawlers for schema management, not hand-written DDL
`RawEventsCrawler` and `CuratedFeaturesCrawler` infer schema and partitions directly from the S3 layout and populate the Data Catalog automatically.

**Why it matters**: the underlying JSON event schema was allowed to evolve during the project (fields added, a "choice"/mixed-type quirk discovered and worked around) — crawler-based schema inference means the Catalog stays truthful without someone hand-maintaining a `CREATE TABLE` statement every time a field changes.

**Alternatives considered**: manually authored Glue Catalog table definitions (via CloudFormation `AWS::Glue::Table` or raw DDL) — more predictable/reviewable, but brittle against exactly the kind of schema drift this raw event stream has, and it re-adds the maintenance burden crawlers exist to remove.

### Choice: a Glue Workflow with one `SCHEDULED` trigger and two `CONDITIONAL` triggers, rather than Step Functions
`StartRawCrawlTrigger` (SCHEDULED, daily 03:00 UTC) → `StartEtlJobTrigger` (CONDITIONAL on crawl success) → `StartCuratedCrawlTrigger` (CONDITIONAL on job success).

**Why it matters**: Glue Workflows are purpose-built for exactly this "crawl → transform → re-crawl" chain and are free to define (you only pay for the underlying crawler/job runs, not for the orchestration layer itself) — Step Functions would add per-state-transition cost and a second orchestration surface to maintain for a linear three-step chain that Glue already models natively.

**Alternatives considered**: 

**Step Functions** — the right call if this chain needed parallel branches, human-approval steps, or cross-service orchestration beyond Glue; this one doesn't. 

**A single Lambda that calls `start_crawler`/`start_job_run`/polls for completion in a loop** — reinvents retry/state tracking that both Glue Workflows and Step Functions already provide, with none of the visibility (the AWS Console's Workflow graph view was used directly during debugging).

### Choice: full recompute every run, job bookmarks explicitly disabled
`"--job-bookmark-option": job-bookmark-disable` — every daily run reprocesses the entire raw event history from scratch, not just yesterday's new files.

**Why it matters**: this is the one Glue-job setting most likely to look like a mistake at first glance (bookmarks exist specifically to avoid reprocessing old data) — but it's deliberate and necessary here: the curated features include rolling 4-week averages and a "launch week" flag, both of which are properties of the **entire** history up to each week, not of any single day's new arrivals. An incremental/bookmarked run literally cannot compute a correct rolling average using only the newest partition — it needs the preceding weeks in scope every time.

**Alternatives considered**: bookmarked incremental processing with a separately maintained rolling-state table (e.g., persist each entity's trailing 4-week sum and update it incrementally) — would reduce compute per run as history grows, but adds real state-management complexity and a new failure mode (state drift) for a dataset that, at this project's scale, fully recomputes in minutes regardless.

### Choice: the ETL job reads raw JSON directly from S3 (`from_options` against the S3 path), bypassing the Glue Catalog table it just crawled
Documented directly in the template: reading through the Catalog (`GetPartitions`) against the tens of thousands of hourly partitions this layout produces caused the job to hang for the entire configured timeout with zero progress — confirmed by two real runs dying exactly at the timeout boundary.

**Why it matters**: this is a genuine, observed AWS Glue behavior (Catalog-partition-listing overhead scaling badly with a very fine-grained hourly partition scheme) worked around by having the Spark job read the S3 prefix directly and filter by the event-type **content** column instead of relying on Catalog partition pruning. The Catalog table is still crawled and kept up to date (useful for ad-hoc Athena queries), it's just not on the ETL job's own critical path anymore.

**Alternatives considered**: coarsening the partition scheme (e.g., daily instead of hourly folders) to make `GetPartitions` cheaper — would have worked too, but changes the partition granularity Stage 1's partition-presence monitoring depends on; reading around the Catalog fixed the actual bottleneck without touching a working, already-relied-upon part of Stage 1.

### Choice: `GlueVersion: 5.0`, `WorkerType: G.1X`, worker count sized per job (8 for the business ETL, 2 for the smaller infra job)
**Why it matters**: G.1X (1 DPU per worker, 4 vCPU/16GB) is Glue's standard general-purpose worker — right-sized for this project's data volumes (hundreds of thousands of small JSON records aggregating to low-hundreds of output rows), where the larger G.2X/G.4X or Graviton-based G.1X.X/G.2X.X variants would just be paying for idle headroom. The business job's worker count was explicitly bumped from 4→8 (and its timeout from 60→120 min) mid-project when a recalibrated, larger backfill (~2x the event volume) pushed runtime past the original timeout — a direct, measured response to an observed near-timeout, not a guess.

**Alternatives considered**: Glue's Auto Scaling worker option (let Glue pick worker count dynamically within a max) — a reasonable choice for unpredictable/spiky workloads; this project's data growth is smooth and roughly predictable session-to-session, so a manually right-sized, fixed worker count was simpler to reason about and just as effective.

### Choice: the infra-capacity track has NO scheduled workflow — it's a one-off job run by hand
Documented directly in the template: this track is a static historical backfill for training, not a continuously-arriving live stream, so `aws glue start-job-run` / `start-crawler` are invoked manually rather than wired into `NorthwindDailyWorkflow`.

**Why it matters**: avoids building recurring-schedule infrastructure for data that, by design, doesn't recur — matching infrastructure to the actual data-arrival pattern rather than defaulting every pipeline to "run daily" out of habit.

**Alternatives considered**: adding it to the same daily workflow as the business track for consistency — rejected specifically because it would mean paying for a Glue Crawler run every single day against data that never changes.

### Choice: curated output in Parquet, partitioned Hive-style (`product_id=.../` etc.)
**Why it matters**: Parquet is columnar and compressed — meaningfully cheaper to scan from both Athena and the SageMaker training scripts (which read it via `pyarrow.dataset`) than row-oriented CSV/JSON would be, and Hive-style partitioning is natively understood by both the Glue Crawler (auto-detects `key=value` partitions with zero extra configuration) and `pyarrow.dataset`'s own partitioning inference.

**Alternatives considered**: CSV — human-readable and simpler to eyeball during debugging, but larger on disk, slower to scan, and untyped (loses the schema-enforcement Parquet gives for free). Newline-delimited JSON — matches the raw layer's format for consistency, but the same columnar/compression benefits of Parquet are lost.

### Choice: a dedicated Glue IAM role (`northwind-glue-etl-role`), explicitly not reusing a pre-existing unrelated role in the account
The template's own description states it directly: "does not touch the unrelated churndb/churn-crawler/churn-job resources."

**Why it matters**: this account had prior, unrelated Glue resources (a `churn-job`/`churndb` setup from other work) before this project started — sharing a role would have either over-permissioned this project's jobs with that older role's access, or risked this project's changes silently affecting an unrelated workload. A dedicated role keeps the two entirely isolated, which is also exactly why the later teardown could safely delete this project's Glue stack while leaving `churn-job` untouched.

**Alternatives considered**: reusing the existing Glue service role — faster to set up, but violates least-privilege and blast-radius isolation for no real benefit.

---

## 3. Stage 3 — SageMaker training

### Choice: SageMaker Training Jobs (ephemeral, on-demand compute) — no persistent notebook instance, no SageMaker Studio domain
Every model (built-in XGBoost, and later Prophet/LightGBM/SARIMAX/scikit-learn) was launched via the `sagemaker` Python SDK from a local script, hitting the SageMaker API to spin up a training instance that terminates the moment the job finishes.

**Why it matters**: this is the single biggest cost-avoidance decision in the whole project. A SageMaker Notebook Instance or Studio domain bills for compute **while it's running, whether or not you're actively using it** — leaving one up between work sessions (easy to forget) is a classic way case-study/learning AWS bills balloon. Training Jobs only bill for the actual minutes a container is training, then the instance is torn down automatically — confirmed directly by this project's own job logs, where most jobs billed well under a minute of actual compute.

**Alternatives considered**: SageMaker Studio (or a classic Notebook Instance) for an interactive, always-on development environment — genuinely nicer for iterative exploration, but the wrong default for a project run in short, spaced-out sessions over multiple weeks, where "always-on" compute would spend most of its life idle and billing anyway. Self-managed EC2/EMR for training — reintroduces instance and cluster lifecycle management SageMaker Training Jobs already handle.

### Choice: SageMaker's **built-in XGBoost algorithm** as the first/baseline model, before adding other frameworks
**Why it matters**: the built-in algorithm image (`sagemaker-xgboost:1.7-1`, AWS-maintained) needs zero custom container work and integrates natively with SageMaker's Automatic Model Tuning — the fastest path to a working, tunable baseline, which is exactly what a first model should optimize for.

**Alternatives considered**: a custom BYOC (Bring Your Own Container) XGBoost image from the start — more control over the exact library version and dependencies, but pure unneeded complexity before there was any evidence the built-in image was insufficient (there never was such evidence).

### Choice: SageMaker Automatic Model Tuning (Bayesian HPO), 20 jobs per tuning round, `max_parallel_jobs=2`
**Why it matters**: Bayesian search uses the results of earlier trials to choose the next hyperparameter combination, converging on a good region of the search space in far fewer trials than grid search would need for the same hyperparameter ranges (5 dimensions for XGBoost: `max_depth`, `eta`, `num_round`, `min_child_weight`, `subsample`). `max_parallel_jobs=2` (rather than higher parallelism) was a deliberate throttle — it directly ran into the account's `ml.m5.large` spot-instance quota (10 instances) when too many tuning rounds were launched simultaneously across tracks/families during the algorithm-comparison round, confirming the throttle was the right instinct even if the eventual concurrent load still needed pacing around it.

**Alternatives considered**: grid search — exhaustive and reproducible, but the number of jobs needed to cover the same 5-dimensional space at comparable resolution would be far higher for no accuracy benefit at this dataset's size. Random search — cheaper than grid, but strictly dominated by Bayesian search here since SageMaker offers Bayesian at the same integration cost.

### Choice: Managed Spot Training (`use_spot_instances=True`) for every job except Prophet
**Why it matters**: observed directly in this project's own job logs, Spot delivered 67–68% cost savings versus on-demand pricing on every job that used it — a substantial, real reduction for compute that's inherently interruption-tolerant (a training job either completes or SageMaker automatically retries it from the last checkpoint/from scratch, with no user-facing consequence beyond a longer wall-clock time).

**Why Prophet was the deliberate exception**: Prophet's dependency install step compiles CmdStan (its Stan backend) from source, which can take several minutes — a Spot interruption mid-compile would waste the entire build with no partial-progress benefit, unlike XGBoost's native checkpointing. Prophet jobs used `use_spot_instances=False` specifically to avoid that failure mode, accepting full on-demand price for a job that's short and infrequent enough for the cost difference to be negligible in absolute terms.

**Alternatives considered**: on-demand for everything (simpler, no interruption risk, but throws away a 2/3 cost reduction for no reason on the interruption-tolerant jobs). Spot for Prophet too, with a longer `max_wait` to absorb interruption-retry overhead — considered and rejected because a wasted CmdStan compile is wasted **wall-clock time** (this project's actual bottleneck during the comparison round), not just wasted money, whereas the other jobs' short, cheap retries don't have that problem.

### Choice: SageMaker Script Mode (`sagemaker.sklearn.estimator.SKLearn` as a common Framework Estimator) for Prophet, LightGBM, SARIMAX, and scikit-learn — rather than 4 separate custom Docker containers
**Why it matters**: none of these four libraries have a dedicated SageMaker Framework Estimator, so the realistic choices were "pick one generic container and `pip install` each library's dependencies into it via `requirements.txt`" (Script Mode) or "build and maintain 4 separate custom container images" (BYOC). Script Mode won because the SageMaker-maintained scikit-learn container already has the training toolkit, S3 I/O, and hyperparameter-passing plumbing built in — each algorithm only needed a `train.py` entry point and a short `requirements.txt`, not a Dockerfile, an ECR repository, or an image-build/push pipeline.

**Alternatives considered**: 

**BYOC** (custom Docker image per algorithm, pushed to ECR) — gives full control over the base image, exact library versions, and OS-level dependencies (relevant if, say, a library needed a system package the scikit-learn container lacks — none of these four did). It's the right call at production scale where image build/test/promotion is already a mature CI/CD pattern; for a 4-algorithm comparison in a case study, it would have meant maintaining 4 Dockerfiles and 4 ECR repos for a benefit (deeper environment control) this project never needed. This trade-off did cost something concrete later: the generic container's pinned scikit-learn version (1.2.1) didn't match the local evaluation environment's newer version (1.9.0), causing a real cross-version unpickling failure that had to be worked around with a pinned local venv — a direct, acknowledged consequence of choosing the shared generic container over per-algorithm control.

### Choice: an explicit `code_location` pointed at the project's own S3 bucket, rather than SageMaker's default session bucket
**Why it matters**: this was a genuine bug fix, not a stylistic preference — the SKLearn Estimator's default behavior is to upload each job's packaged source code to a SageMaker-managed default bucket outside this project's own bucket, which the project's deliberately least-privilege IAM role has no grant on. The training container's own source-code download failed with a real `403 Forbidden` until `code_location` was pointed at the project bucket's already-permitted `training/{track}/code/` prefix — no new IAM statement needed, just directing the upload somewhere the existing policy already covers.

**Alternatives considered**: adding a new IAM statement granting access to SageMaker's default bucket instead — works, but widens the role's permissions to a bucket outside this project's own data boundary for no reason, when redirecting the upload to an already-covered prefix achieves the same result with a narrower policy.

### Choice: SageMaker Model Registry (`AWS::SageMaker::ModelPackageGroup`, one per forecasting track) instead of a custom tracking table or an external tool like MLflow
**Why it matters**: Model Package Groups are free to maintain (only the S3-stored model artifacts they reference cost anything), version every registered model automatically, and carry a `PendingManualApproval` gate by default — meaning nothing gets promoted to "approved" without an explicit human decision, which matched this project's actual workflow of registering multiple competing versions (v1 through v4, across two tracks) and deciding per-track which one to approve based on the evaluation reports.

**Alternatives considered**: a self-hosted or managed MLflow tracking server — richer experiment-comparison UI, but it's a service that needs to run continuously (cost + operational surface) for a project that already has its comparison logic in `compare_results.py` and its findings in versioned Markdown reports; the Model Registry's job here is narrowly "which artifact is the current candidate," not full experiment tracking, and it does that narrow job for free. A hand-rolled DynamoDB table of job metadata — reinvents versioning and approval-state tracking the Model Registry already provides natively.

### Choice: IAM role scoped to exactly three S3 prefixes (`curated/features*`, `training/*`, `models/*`) plus two specific ECR repositories
**Why it matters**: the SageMaker execution role cannot read or write anywhere else in the bucket (not `raw/`, nothing outside this project's data at all), and can only pull the two specific container images (`sagemaker-xgboost`, `sagemaker-scikit-learn`) this project actually uses — not blanket ECR access. This is the same least-privilege discipline applied consistently across every stage's execution role.

**Alternatives considered**: a broader `s3:*` grant on the whole bucket for convenience during active development (would have avoided several of the IAM-related debugging sessions this project actually hit) — rejected throughout the project specifically because those debugging sessions, while inconvenient in the moment, are the direct evidence that the narrow scoping was doing its job.

---

## 4. Cross-cutting decisions

### Choice: AWS SAM + raw CloudFormation as the IaC tool, one template per stage
Stage 1 uses `AWS::Serverless::*` SAM transforms (built for Lambda-centric serverless apps); Stage 2 and Stage 3 use plain `AWS::Glue::*`/`AWS::SageMaker::*`/`AWS::IAM::*` CloudFormation resources (no serverless-specific shorthand needed, since neither stage is Lambda-centric).

**Why it matters**: every resource in the project is declared in version-controlled YAML, deployed via `sam deploy`/`aws cloudformation deploy`, and — critically for the eventual teardown — removable as a single atomic unit via `aws cloudformation delete-stack` rather than by hunting down and deleting individual resources by hand. One template per stage (rather than one giant template) let each stage be deployed, updated, and eventually torn down independently, matching how the stages were actually built incrementally across sessions.

**Alternatives considered**: 

**Terraform** — equally capable, cross-cloud, and arguably nicer state-diffing UX; not chosen because there was no cross-cloud requirement and staying inside native CloudFormation/SAM avoided adding a second state-management system (Terraform state files) to a project that could rely on CloudFormation's own managed state instead. 

**AWS CDK** — generates CloudFormation from actual code (Python/TypeScript), which is nice for programmatic resource generation at scale; overkill for templates of this size, and it would have added a build/synth step for no benefit at ~3 templates total. 

**ClickOps (manual console configuration)** — explicitly rejected throughout; every resource in this write-up exists because it's declared somewhere, which is also exactly why the "diff deployed code against committed code" check done immediately before teardown could confirm byte-for-byte that nothing had drifted out of version control.

### Choice: region `eu-west-2` (London) for every resource
**Why it matters**: consistency — every stage's resources, the S3 bucket, and all IAM role trust policies live in one region, which avoids cross-region data-transfer cost and latency, and keeps every `describe-*`/`list-*` command in this write-up's own debugging sessions simple (no `--region` juggling between stages).

**Alternatives considered**: `us-east-1` — cheapest region for most services and the default for many AWS tutorials; not chosen since there was no cost delta large enough to matter at this scale, and keeping the account's primary working region aligned with wherever the operator is actually located has a real (if small) latency benefit for interactive work.

### Choice: the account ID and email addresses are masked in every committed log (`7XXXXXXXXXXX`, first-letter-plus-X), but bucket names, IAM role names, resource names, and the region are left fully visible
**Why it matters**: account IDs and personal email addresses are the specific pieces of information that identify *whose* account this is; resource names, bucket names, and the region are needed in full to make the committed `SCRIPT_LOG.md` actually useful as a reproducible record — a masked bucket name would make every logged command uncopyable.

**Alternatives considered**: masking everything indiscriminately (simpler rule, but destroys the log's value as an actual runbook). Masking nothing (simplest, but publishes the account ID and a real email address to a public-facing GitHub repo for no benefit).

---

## 5. Teardown methodology

### Choice: tear down via `aws cloudformation delete-stack`, not manual per-resource deletion
Both cost-incurring stacks (`northwind-ingestion-sim`, `northwind-etl-pipeline`) were removed with a single `delete-stack` call each, rather than individually deleting the ~27 resources they contained (Lambdas, API Gateway, EventBridge rules, SNS topic/subscription, CloudWatch alarm, Glue jobs/crawlers/workflow/triggers, IAM roles).

**Why it matters**: CloudFormation deletes resources in dependency-aware order automatically (e.g., it won't try to delete an IAM role while a Lambda still references it), which manual deletion has to get right by hand every time. It's also atomic and auditable — the stack's event history is a complete record of exactly what was removed and when, and because every resource originated from the same version-controlled template, the entire stack is trivially re-creatable later via the same `sam deploy`/`cloudformation deploy` commands already in `SCRIPT_LOG.md`, with no risk of forgetting a resource on the way back up either.

**Alternatives considered**: deleting resources individually via the console or targeted CLI calls — gives more granular control (useful if only *some* resources in a stack needed removal), but for this teardown the entire stack's contents were in scope for deletion, so the extra control bought nothing and the extra manual sequencing (which resource can be deleted before which other one) is exactly the class of mistake CloudFormation exists to prevent.

### Choice: inventory and risk-rank everything *before* deleting anything
Before any `delete-stack` call, the actual sequence run was: (1) list every CloudFormation stack in the account, (2) check specifically for the highest-cost-risk resources first — SageMaker Endpoints, Notebook Instances, and Studio domains, since idle *compute* left running is the single most expensive mistake possible here — (3) list every resource inside each project stack to see exactly what deleting it would remove, (4) check EventBridge rule and Glue trigger schedule state directly (`cron(...)`, `ENABLED`/`ACTIVATED`) to confirm which resources were actually causing recurring cost versus which were merely *capable* of costing money if invoked, and (5) a final sweep for EC2 instances, NAT Gateways, and RDS instances — the other classic categories of "silently billing while idle" resources this project's architecture didn't use, but that were worth explicitly ruling out rather than assuming.

**Why it matters**: "delete everything that could incur cost" is easy to over-execute (deleting things with genuinely zero idle cost, like Lambda function definitions or IAM roles, which don't bill anything while unused) or under-execute (missing something that's quietly billing). The inventory-first approach meant the actual deletion targeted precisely the two *schedules* driving real recurring cost (the hourly EventBridge-triggered ingestion chain, and the daily Glue-triggered ETL chain) and everything structurally attached to them — not a blind sweep.

### Choice: what was explicitly preserved, and why each one is genuinely zero-cost to keep
- **S3 bucket and all its data** (`raw/`, `curated/`, `training/`, `models/`) — explicitly in scope per the request; S3 storage at this project's data volume (well under a GB) costs fractions of a cent per month, and it's the one thing every other stage's outputs depend on.
- **`northwind-training-pipeline` CloudFormation stack** — contains only an IAM role and two SageMaker Model Package Groups. IAM roles have no cost at all, idle or not. Model Package Groups (the model registry — every registered version across all four training rounds, v1 through v4) are pure metadata pointing at S3 artifacts; AWS doesn't charge anything to retain them.
- **SageMaker training/tuning job history** — not a deletable "resource" in the billing sense at all; completed job records are retained by AWS as metadata at no cost, and deleting them would only destroy the project's own audit trail for no financial benefit.
- **`aws-sam-cli-managed-default` stack** — SAM's own bootstrap stack (a small S3 bucket used for `sam deploy` packaging artifacts); not something this project created intentionally, storage cost is negligible, and deleting it would just force SAM to silently recreate it on the next deploy anyway.
- **The unrelated `churn-job` Glue job** — pre-existing, out of this project's scope entirely (the ETL stack's own template description explicitly calls out that it doesn't touch this resource); left alone on inspection rather than assumed safe to delete.

### Choice: verify after deleting, not just after issuing the delete command
After both `delete-stack` calls returned `DELETE_IN_PROGRESS`, the actual stack status was polled until AWS confirmed each stack no longer existed, followed by a direct re-check of every resource category that should now be empty (EventBridge rules, Lambda functions, Glue triggers) alongside every category that should be untouched (S3 bucket contents, SageMaker Model Package Groups, remaining CloudFormation stacks).

**Why it matters**: `delete-stack` returning successfully only confirms the deletion *started*, not that it *completed* cleanly — some resources can fail to delete (e.g., an S3 bucket that still has objects in it, which CloudFormation won't force-delete by default) and leave a stack in `DELETE_FAILED`. Confirming actual empty state after the fact, rather than trusting the initial API response, is what turns "I issued a teardown command" into "the teardown is verified complete."

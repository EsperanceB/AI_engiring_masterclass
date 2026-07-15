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

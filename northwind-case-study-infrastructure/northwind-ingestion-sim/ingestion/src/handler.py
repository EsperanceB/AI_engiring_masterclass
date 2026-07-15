import base64
import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")

BUCKET_NAME = os.environ["BUCKET_NAME"]
RAW_PREFIX = os.environ.get("RAW_PREFIX", "raw/events")

_SAFE_CHARS = re.compile(r"[^A-Za-z0-9_\-]")


def _sanitize(value: str, fallback: str) -> str:
    value = (value or "").strip()
    if not value:
        return fallback
    return _SAFE_CHARS.sub("_", value)[:200]


def _response(status_code: int, body: dict) -> dict:
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body),
    }


def lambda_handler(event, context):
    raw_body = event.get("body")
    if raw_body is None:
        return _response(400, {"error": "missing request body"})

    if event.get("isBase64Encoded"):
        raw_body = base64.b64decode(raw_body).decode("utf-8")

    try:
        payload = json.loads(raw_body)
    except (json.JSONDecodeError, TypeError):
        logger.warning("invalid JSON body: %s", raw_body[:500])
        return _response(400, {"error": "body is not valid JSON"})

    if not isinstance(payload, dict):
        return _response(400, {"error": "body must be a JSON object"})

    event_type = payload.get("event_type")
    if not event_type or not isinstance(event_type, str):
        return _response(400, {"error": "event_type is required"})

    # Arrival time drives partitioning (deliberately independent of the
    # client-supplied, intentionally messy `timestamp` field, which is
    # preserved as-is inside the stored object for later ETL to parse).
    arrival_epoch_ms = event.get("requestContext", {}).get("timeEpoch")
    if arrival_epoch_ms:
        arrival_dt = datetime.fromtimestamp(arrival_epoch_ms / 1000, tz=timezone.utc)
    else:
        arrival_dt = datetime.now(timezone.utc)

    safe_event_type = _sanitize(event_type, "unknown")
    event_id = payload.get("event_id")
    safe_event_id = _sanitize(str(event_id) if event_id else "", uuid.uuid4().hex)
    suffix = uuid.uuid4().hex[:8]

    key = (
        f"{RAW_PREFIX}/{safe_event_type}/"
        f"{arrival_dt:%Y}/{arrival_dt:%m}/{arrival_dt:%d}/{arrival_dt:%H}/"
        f"{safe_event_id}-{suffix}.json"
    )

    try:
        s3.put_object(
            Bucket=BUCKET_NAME,
            Key=key,
            Body=json.dumps(payload).encode("utf-8"),
            ContentType="application/json",
        )
    except Exception:
        logger.exception("failed to write event to S3")
        return _response(500, {"error": "internal error writing event"})

    logger.info("stored event key=%s event_type=%s event_id=%s", key, event_type, event_id)
    return _response(201, {"status": "ok", "key": key, "event_id": event_id})

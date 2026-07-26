"""Backfill historical synthetic events directly into S3.

Reuses the exact same product catalog, event schemas, and mess-injection
logic as the live hourly simulator (ingestion/src_simulator/handler.py), but
writes straight to S3 via boto3 instead of POSTing to the ingestion API -
generating ~100k+ historical events through the real HTTP path would be far
too slow/costly. This is a one-off bulk data-generation utility, not part
of the deployed pipeline.

Fabricates WEEKS_TO_BACKFILL weeks of history ending the week before the
current (real) week, so it never overwrites genuine live data. Weekly
session volume follows a mild randomized growth trend (MIN_SESSIONS_PER_WEEK
-> MAX_SESSIONS_PER_WEEK across the span, +/-20% weekly noise) so the
resulting dataset is realistic enough to be useful for training/fine-tuning,
while still being clearly synthetic.
"""

import argparse
import json
import math
import random
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import boto3

BUCKET_NAME = "northwind-case-study-ml-ai-engineering"
RAW_PREFIX = "raw/events"
AWS_PROFILE = "northwind"

PRODUCTS = [
    {"id": "prod_orbit", "name": "Orbit CRM"},
    {"id": "prod_ledger", "name": "Ledger Books"},
    {"id": "prod_pulse", "name": "Pulse Analytics"},
]
PLAN_TIERS = ["starter", "professional", "enterprise"]
CANCEL_REASONS = ["too_expensive", "missing_features", "switched_competitor", "no_reason_given"]
TZ_OFFSETS = ["+02:00", "-05:00", "+09:00", "-08:00"]

WEEKS_TO_BACKFILL = 104
MIN_SESSIONS_PER_WEEK = 80
# Recalibrated from 250: real live ingestion (running since 2026-07-13) has
# been producing ~350-410 new_subscriptions/week/product - roughly double
# what a 250-session ceiling could ever produce even at ~70% conversion
# (250*0.7=175, matching the ORIGINAL backfill's observed train max of 195).
# This created a hard step-change exactly at the backfill/live-data seam
# (see MODEL_PERFORMANCE_REPORT.md). 550*0.7=385 lands in the middle of the
# observed live range, giving the growth trend a smooth handoff instead.
MAX_SESSIONS_PER_WEEK = 550
WEEKLY_NOISE = 0.20  # +/- 20%

MAX_WORKERS = 64


def pick(seq):
    return random.choice(seq)


def random_event_id():
    return "evt_" + uuid.uuid4().hex[:12]


def format_timestamp(dt_utc):
    r = random.random()
    base = dt_utc.strftime("%Y-%m-%dT%H:%M:%S")
    if r < 0.40:
        return base + "Z"
    elif r < 0.65:
        return base + "+00:00"
    elif r < 0.85:
        return base + pick(TZ_OFFSETS)
    else:
        return dt_utc.strftime("%Y-%m-%d %H:%M:%S")


def inject_mess(payload):
    if "plan_tier" in payload and random.random() < 0.15:
        payload["plan"] = payload.pop("plan_tier")
    if "seats" in payload and random.random() < 0.10:
        if random.random() < 0.5:
            payload["seats"] = None
        else:
            del payload["seats"]
    return payload


def clamp_to_week(dt, week_start):
    week_end = week_start + timedelta(days=7) - timedelta(seconds=1)
    if dt < week_start:
        return week_start
    if dt > week_end:
        return week_end
    return dt


def build_event(event_type, session_id, customer_id, product_id, event_dt, extra=None):
    payload = {
        "event_id": random_event_id(),
        "event_type": event_type,
        "customer_id": customer_id,
        "product_id": product_id,
        "timestamp": format_timestamp(event_dt),
        "session_id": session_id,
    }
    if extra:
        payload.update(extra)
    return inject_mess(payload), event_dt


def s3_key_for(event_type, event_dt, event_id):
    suffix = uuid.uuid4().hex[:8]
    return (
        f"{RAW_PREFIX}/{event_type}/"
        f"{event_dt:%Y}/{event_dt:%m}/{event_dt:%d}/{event_dt:%H}/"
        f"{event_id}-{suffix}.json"
    )


def generate_session(week_index, week_start, product, session_index, events_out):
    """Non-blocking equivalent of the live simulator's per-session state
    machine: trial_started -> 70% new_subscription -> 0-3 seat_added (50%
    continue chance each) -> 20% cancellation. All timestamps are clamped
    into [week_start, week_start+7d) so weekly aggregation stays clean."""
    session_id = "sess_" + uuid.uuid4().hex[:6]
    customer_id = f"cust_{1000 + week_index}_{session_index}_{uuid.uuid4().hex[:4]}"
    plan_tier = pick(PLAN_TIERS)

    cursor = week_start + timedelta(
        seconds=random.uniform(0, 7 * 24 * 3600 - 1)
    )

    def emit(event_type, extra=None):
        nonlocal cursor
        cursor = clamp_to_week(cursor, week_start)
        payload, dt = build_event(event_type, session_id, customer_id, product["id"], cursor, extra)
        events_out.append((payload, dt))
        # 5% duplicate resend - same event_id, a few minutes later, still
        # clamped to the same week.
        if random.random() < 0.05:
            dup_dt = clamp_to_week(cursor + timedelta(minutes=random.uniform(0.3, 30)), week_start)
            dup_payload = dict(payload)
            dup_payload["timestamp"] = format_timestamp(dup_dt)
            events_out.append((dup_payload, dup_dt))

    emit("trial_started", {"plan_tier": plan_tier})
    cursor += timedelta(hours=random.uniform(0.5, 48))

    if random.random() < 0.70:
        seats = random.randint(1, 10)
        emit("new_subscription", {"plan_tier": plan_tier, "seats": seats})

        seat_events = 0
        while seat_events < 3 and random.random() < 0.5:
            cursor += timedelta(hours=random.uniform(1, 72))
            emit("seat_added", {"seats": random.randint(1, 5)})
            seat_events += 1

        cursor += timedelta(hours=random.uniform(1, 96))
        if random.random() < 0.20:
            emit("cancellation", {"reason": pick(CANCEL_REASONS)})


def sessions_for_week(week_index, total_weeks):
    # Linear growth trend from MIN to MAX across the backfill span, plus
    # per-week random noise. week_index counts backward from the most
    # recent backfilled week (0) to the oldest (total_weeks-1), so growth
    # trends UP as week_index decreases (more recent = more volume).
    progress = 1.0 - (week_index / max(1, total_weeks - 1))
    base = MIN_SESSIONS_PER_WEEK + (MAX_SESSIONS_PER_WEEK - MIN_SESSIONS_PER_WEEK) * progress
    noise = random.uniform(1 - WEEKLY_NOISE, 1 + WEEKLY_NOISE)
    return max(1, round(base * noise))


def upload_event(s3, payload, event_dt):
    key = s3_key_for(payload["event_type"], event_dt, payload["event_id"])
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=json.dumps(payload).encode("utf-8"),
        ContentType="application/json",
    )
    return key


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--weeks", type=int, default=WEEKS_TO_BACKFILL)
    parser.add_argument("--dry-run", action="store_true", help="Generate but do not upload; print counts only.")
    parser.add_argument(
        "--end-week-start",
        type=str,
        default=None,
        help=(
            "ISO date (YYYY-MM-DD, must be a Monday) for the most recent week "
            "to backfill, exclusive of real live data. Defaults to the "
            "current real-world week if omitted - but real ingestion has "
            "been running continuously, so on a re-run this MUST be pinned "
            "explicitly to the day before the first real live week "
            "(2026-07-13), i.e. pass 2026-07-06, or a naive default here "
            "would overlap with genuine live data."
        ),
    )
    args = parser.parse_args()

    total_weeks = args.weeks

    if args.end_week_start:
        current_week_start = datetime.strptime(args.end_week_start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    else:
        now = datetime.now(timezone.utc)
        current_week_start = (now - timedelta(days=now.weekday())).replace(
            hour=0, minute=0, second=0, microsecond=0
        )

    session = boto3.Session(profile_name=AWS_PROFILE)
    s3 = session.client("s3")

    all_events = []
    for week_index in range(1, total_weeks + 1):
        week_start = current_week_start - timedelta(weeks=week_index)
        for product in PRODUCTS:
            n_sessions = sessions_for_week(week_index - 1, total_weeks)
            week_events = []
            for session_index in range(n_sessions):
                generate_session(week_index, week_start, product, session_index, week_events)
            all_events.extend(week_events)
        print(f"week -{week_index} ({week_start:%Y-%m-%d}): generated, running total = {len(all_events)}")

    print(f"\nTotal events generated: {len(all_events)}")

    if args.dry_run:
        print("Dry run - not uploading.")
        return

    print(f"Uploading with {MAX_WORKERS} concurrent workers...")
    uploaded = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(upload_event, s3, payload, dt) for payload, dt in all_events]
        for i, fut in enumerate(futures, 1):
            fut.result()
            uploaded += 1
            if uploaded % 5000 == 0:
                print(f"  uploaded {uploaded}/{len(all_events)}")

    print(f"Done. Uploaded {uploaded} events.")


if __name__ == "__main__":
    main()

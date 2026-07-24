import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

# ---------------------------------------------------------------------------
# Job bootstrap
# ---------------------------------------------------------------------------
args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "RAW_EVENTS_PATH", "OUTPUT_PATH"],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# Every naive (no-offset) timestamp string in the raw data is ALREADY UTC
# (see format_timestamp() in the ingestion simulator - the 15% branch just
# omits the offset, it doesn't shift the clock). Session tz is pinned to UTC
# so that naive-string parse is interpreted as UTC rather than whatever the
# cluster's local default happens to be, and offset-aware parses normalize
# predictably too.
spark.conf.set("spark.sql.session.timeZone", "UTC")

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

RAW_EVENTS_PATH = args["RAW_EVENTS_PATH"]
OUTPUT_PATH = args["OUTPUT_PATH"].rstrip("/")

ROLLING_LOOKBACK_WEEKS = 4

METRIC_COLUMNS = [
    "new_trials",
    "new_subscriptions",
    "subscription_seats",
    "seats_added",
    "cancellations",
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def read_raw_events() -> DataFrame:
    # Deliberately NOT reading via the Glue Catalog table (from_catalog) -
    # the S3 key layout (event_type/yyyy/mm/dd/hh) produces tens of
    # thousands of partitions with ~104 weeks of history, and GetPartitions
    # against that many was the first bottleneck found (job hung for the
    # full 60min timeout with zero progress on two separate runs). Reading
    # directly from S3 via from_options sidesteps Catalog partition
    # enumeration entirely - fine since the transform filters by the
    # event_type CONTENT column, not S3 partition values.
    #
    # groupSize is measured in BYTES, and this dataset is ~137k files
    # averaging only ~220 bytes each (confirmed via `aws s3 ls --summarize`:
    # 30,703,947 bytes / 138,603 objects). The previous 10MB (10485760)
    # groupSize therefore grouped ~47,000 files into EACH group, collapsing
    # the whole read down to just 3 tasks total (matching the 3 executors
    # exactly) - confirmed in the Glue driver logs: Stage 0 ran exactly 3
    # tasks, each sequentially reading ~45,700 files and taking 43-50
    # minutes, which is what actually burned the full timeout. 65536 (64KB)
    # targets ~290 files/group -> ~480 tasks, giving real parallelism
    # across the executors/cores instead of 3 giant sequential file-read
    # tasks.
    dyf = glueContext.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={
            "paths": [RAW_EVENTS_PATH],
            "recurse": True,
            "groupFiles": "inPartition",
            "groupSize": "65536",
        },
        format="json",
        transformation_ctx="read_raw_events",
    )
    return dyf.toDF()


def col_or_null(df: DataFrame, name: str):
    """Defensive guard: a crawler-inferred column only exists if at least
    one crawled file contained that key."""
    return F.col(name) if name in df.columns else F.lit(None).cast("string")


def parse_event_timestamp(raw_ts_col):
    """Parses all 4 mixed raw `timestamp` formats into one UTC
    TimestampType column, never raising on a mismatched format.

    Formats handled:
      - 2026-07-16T14:03:11Z                          (Zulu / UTC)
      - 2026-07-16T14:03:11+00:00                     (explicit zero offset)
      - 2026-07-16T14:03:11+09:00 / -05:00 / -08:00   (real UTC offsets)
      - 2026-07-16 14:03:11                           (naive -> assumed UTC)

    The 'XXX' offset pattern token accepts BOTH a literal 'Z' and a
    numeric '+HH:MM'/'-HH:MM' offset, so a single to_timestamp() pattern
    covers the first three formats. The 4th (naive) format has a space
    instead of 'T' and no offset, so it needs its own pattern.
    """
    with_offset = F.to_timestamp(raw_ts_col, "yyyy-MM-dd'T'HH:mm:ssXXX")
    naive_utc = F.to_timestamp(raw_ts_col, "yyyy-MM-dd HH:mm:ss")
    return F.coalesce(with_offset, naive_utc)


def clean_common(df: DataFrame) -> DataFrame:
    """event_ts + dedup - common to all 4 streams."""
    cleaned = df.withColumn("event_ts", parse_event_timestamp(F.col("timestamp")))
    # The 5%-injected duplicates are byte-identical resends of the same
    # event_id a few hundred ms-2s later; keep exactly one row per event_id.
    return cleaned.dropDuplicates(["event_id"])


def with_canonical_plan_tier(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "plan_tier_clean",
        F.coalesce(col_or_null(df, "plan_tier"), col_or_null(df, "plan")),
    )


def with_clean_seats(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "seats_clean",
        F.coalesce(col_or_null(df, "seats").cast("int"), F.lit(0)),
    )


def week_start_col(ts_col):
    # Spark's WEEK truncation is ISO-8601: Monday is day 1 of the week.
    return F.to_date(F.date_trunc("week", ts_col))


# ---------------------------------------------------------------------------
# Read the raw events directly from S3 (event_type is a real field in every
# JSON object's content, not just an S3 folder name) - a nullable union of
# every event type's fields, since plan_tier/plan/seats/reason are simply
# absent/null on rows where that event type doesn't use them.
# Clean once, then split into the 4 logical streams by event_type.
# ---------------------------------------------------------------------------
all_events = with_clean_seats(
    with_canonical_plan_tier(clean_common(read_raw_events()))
)

trial_started = all_events.filter(F.col("event_type") == "trial_started")
new_subscription = all_events.filter(F.col("event_type") == "new_subscription")
seat_added = all_events.filter(F.col("event_type") == "seat_added")
cancellation = all_events.filter(F.col("event_type") == "cancellation")

# ---------------------------------------------------------------------------
# Aggregate each cleaned stream to (product_id, week_start) grain
# ---------------------------------------------------------------------------
trials_agg = (
    trial_started.withColumn("week_start", week_start_col(F.col("event_ts")))
    .groupBy("product_id", "week_start")
    .agg(F.count(F.lit(1)).alias("new_trials"))
)

subs_agg = (
    new_subscription.withColumn("week_start", week_start_col(F.col("event_ts")))
    .groupBy("product_id", "week_start")
    .agg(
        F.count(F.lit(1)).alias("new_subscriptions"),
        F.sum("seats_clean").alias("subscription_seats"),
    )
)

seats_agg = (
    seat_added.withColumn("week_start", week_start_col(F.col("event_ts")))
    .groupBy("product_id", "week_start")
    .agg(F.sum("seats_clean").alias("seats_added"))
)

cancel_agg = (
    cancellation.withColumn("week_start", week_start_col(F.col("event_ts")))
    .groupBy("product_id", "week_start")
    .agg(F.count(F.lit(1)).alias("cancellations"))
)

# Every (product_id, week_start) pair with ANY real activity in ANY stream.
activity = (
    trials_agg.select("product_id", "week_start")
    .unionByName(subs_agg.select("product_id", "week_start"))
    .unionByName(seats_agg.select("product_id", "week_start"))
    .unionByName(cancel_agg.select("product_id", "week_start"))
    .distinct()
)

metrics = (
    activity.join(trials_agg, ["product_id", "week_start"], "left")
    .join(subs_agg, ["product_id", "week_start"], "left")
    .join(seats_agg, ["product_id", "week_start"], "left")
    .join(cancel_agg, ["product_id", "week_start"], "left")
    .fillna(0, subset=METRIC_COLUMNS)
)

# ---------------------------------------------------------------------------
# Dense per-product weekly scaffold. If a product ever had a week with
# LITERALLY ZERO events across all 4 streams, that week has no row in
# `metrics` at all. A window with rowsBetween(-4, -1) counts *rows*, not
# calendar weeks - without this scaffold, a silently-missing quiet week
# would let the rolling average skip right over it instead of counting it
# as a true zero, inflating the average. The scaffold is built PER PRODUCT
# from that product's own earliest active week (never inventing activity
# before a product's real first event) through the dataset's global latest
# active week.
# ---------------------------------------------------------------------------
global_max_week = metrics.agg(F.max("week_start")).first()[0]

product_bounds = (
    metrics.groupBy("product_id")
    .agg(F.min("week_start").alias("min_week"))
    .withColumn("max_week", F.lit(global_max_week))
)

scaffold = product_bounds.withColumn(
    "week_start",
    F.explode(
        F.sequence(F.col("min_week"), F.col("max_week"), F.expr("interval 7 days"))
    ),
).select("product_id", "week_start")

dense = scaffold.join(metrics, ["product_id", "week_start"], "left").fillna(
    0, subset=METRIC_COLUMNS
)

# ---------------------------------------------------------------------------
# Feature engineering
# ---------------------------------------------------------------------------
product_partition = Window.partitionBy("product_id")
rolling_window = Window.partitionBy("product_id").orderBy("week_start").rowsBetween(
    -ROLLING_LOOKBACK_WEEKS, -1
)
# Plain lag (not rowsBetween) over the same dense, gap-filled series as the
# rolling window above - computed over `dense` (post-scaffold), not the
# pre-scaffold `metrics`, so lag(col, 1) means a true "previous calendar
# week" even across a week that had zero activity, not "previous row that
# happened to exist."
lag_window = Window.partitionBy("product_id").orderBy("week_start")

features = (
    dense.withColumn("week_of_year", F.weekofyear("week_start"))
    .withColumn(
        "is_launch_week",
        F.col("week_start") == F.min("week_start").over(product_partition),
    )
    .withColumn("new_subs_4wk_avg", F.avg("new_subscriptions").over(rolling_window))
    # Leakage-safe predictors for forecasting week W's new_subscriptions:
    # same-week new_trials/seats_added/cancellations are look-ahead leakage
    # (you wouldn't know this week's numbers before the week happens), so
    # only their PRIOR week's values are safe to use as training features.
    .withColumn("lag_1_new_trials", F.lag("new_trials", 1).over(lag_window))
    .withColumn("lag_1_new_subscriptions", F.lag("new_subscriptions", 1).over(lag_window))
    .withColumn("lag_1_seats_added", F.lag("seats_added", 1).over(lag_window))
    .withColumn("lag_1_cancellations", F.lag("cancellations", 1).over(lag_window))
)

output_columns = [
    "product_id",
    "week_start",
    "week_of_year",
    "new_trials",
    "new_subscriptions",
    "subscription_seats",
    "seats_added",
    "cancellations",
    "is_launch_week",
    "new_subs_4wk_avg",
    "lag_1_new_trials",
    "lag_1_new_subscriptions",
    "lag_1_seats_added",
    "lag_1_cancellations",
]

# ---------------------------------------------------------------------------
# Write partitioned Parquet. Full static overwrite every run, on purpose:
# there is no job bookmark (rolling averages / launch-week both need the
# complete event history every run, not just yesterday's new files), so the
# curated output is fully, idempotently recomputed each day.
# ---------------------------------------------------------------------------
(
    features.select(*output_columns)
    .repartition("product_id")
    .write.mode("overwrite")
    .partitionBy("product_id")
    .parquet(OUTPUT_PATH)
)

job.commit()

import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "RAW_INFRA_PATH", "OUTPUT_PATH"],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

RAW_INFRA_PATH = args["RAW_INFRA_PATH"]
OUTPUT_PATH = args["OUTPUT_PATH"].rstrip("/")

ROLLING_LOOKBACK_WEEKS = 4
# Distinct planning-policy constant from the generator's internal 65.0
# target (a hidden data-generating parameter) - this is the threshold an
# ops team would actually apply when reading the curated output, not
# something the model needs to "discover" matches the generator exactly.
TARGET_UTILIZATION_PCT = 70.0

METRIC_COLUMNS = ["avg_cpu_pct", "avg_mem_pct", "capacity_units_provisioned"]


def read_raw_infra_metrics() -> DataFrame:
    # Same direct-S3-read approach proven necessary for raw/events/ (Bug 1
    # from the business track): reads straight from S3 rather than through
    # a Glue Catalog table, avoiding partition-metadata overhead entirely.
    # ~2,240 files averaging a few hundred bytes each - groupSize sized
    # deliberately (not left at a default) targeting ~75 files/group
    # (~30 tasks), applying the same calculation discipline that fixed
    # Bug 2 on the business track, this time proactively rather than after
    # a timeout.
    dyf = glueContext.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={
            "paths": [RAW_INFRA_PATH],
            "recurse": True,
            "groupFiles": "inPartition",
            "groupSize": "32768",
        },
        format="json",
        transformation_ctx="read_raw_infra_metrics",
    )
    return dyf.toDF()


def week_start_col(ts_col):
    return F.to_date(F.date_trunc("week", ts_col))


def as_double(df: DataFrame, col_name: str) -> DataFrame:
    """Defensive coercion to a plain double column. Glue's DynamicFrame
    JSON schema inference can merge a numeric column into a
    struct<double:DOUBLE,int:INT> "choice" type if it samples files whose
    values happen to look integral vs fractional across the ~2,200 small
    files - confirmed via a real AnalysisException on avg(avg_mem_pct)
    otherwise. Handles both the struct case (coalesce sub-fields) and the
    already-plain-numeric case (a no-op cast) so this is safe regardless of
    which shape Glue happened to infer on a given run."""
    field_type = dict(df.dtypes)[col_name]
    if field_type.startswith("struct"):
        return df.withColumn(
            col_name,
            F.coalesce(F.col(f"{col_name}.double"), F.col(f"{col_name}.int").cast("double")),
        )
    return df.withColumn(col_name, F.col(col_name).cast("double"))


raw = read_raw_infra_metrics().withColumn("event_ts", F.to_timestamp("timestamp"))
raw = as_double(raw, "avg_cpu_pct")
raw = as_double(raw, "avg_mem_pct")

week_agg = (
    raw.withColumn("week_start", week_start_col(F.col("event_ts")))
    .groupBy("service_id", "product_id", "week_start")
    .agg(
        F.avg("avg_cpu_pct").alias("avg_cpu_pct"),
        F.avg("avg_mem_pct").alias("avg_mem_pct"),
        # Constant within a week by construction (reviewed every 4 weeks),
        # max() just picks the single value out safely.
        F.max("capacity_units_provisioned").alias("capacity_units_provisioned"),
        F.count(F.lit(1)).alias("days_observed"),
    )
)

# ---------------------------------------------------------------------------
# Dense per-service weekly scaffold - same pattern/reasoning as the business
# ETL (rowsBetween window needs true calendar-week density). Cheap insurance
# even though this fully-synthetic series should already be dense.
# ---------------------------------------------------------------------------
global_max_week = week_agg.agg(F.max("week_start")).first()[0]

service_bounds = (
    week_agg.groupBy("service_id", "product_id")
    .agg(F.min("week_start").alias("min_week"))
    .withColumn("max_week", F.lit(global_max_week))
)

scaffold = service_bounds.withColumn(
    "week_start",
    F.explode(F.sequence(F.col("min_week"), F.col("max_week"), F.expr("interval 7 days"))),
).select("service_id", "product_id", "week_start")

dense = scaffold.join(week_agg, ["service_id", "product_id", "week_start"], "left").fillna(
    0, subset=METRIC_COLUMNS
)

service_partition = Window.partitionBy("service_id")
lag_window = Window.partitionBy("service_id").orderBy("week_start")
rolling_window = Window.partitionBy("service_id").orderBy("week_start").rowsBetween(
    -ROLLING_LOOKBACK_WEEKS, -1
)

features = (
    dense.withColumn("week_of_year", F.weekofyear("week_start"))
    .withColumn("lag_1_avg_cpu_pct", F.lag("avg_cpu_pct", 1).over(lag_window))
    .withColumn("lag_1_avg_mem_pct", F.lag("avg_mem_pct", 1).over(lag_window))
    .withColumn("rolling_4wk_avg_cpu_pct", F.avg("avg_cpu_pct").over(rolling_window))
    .withColumn(
        "recommended_capacity_units",
        F.ceil(F.col("capacity_units_provisioned") * F.col("avg_cpu_pct") / F.lit(TARGET_UTILIZATION_PCT)),
    )
    .withColumn("headroom_pct", F.lit(TARGET_UTILIZATION_PCT) - F.col("avg_cpu_pct"))
)

output_columns = [
    "product_id",
    "service_id",
    "week_start",
    "week_of_year",
    "avg_cpu_pct",
    "avg_mem_pct",
    "capacity_units_provisioned",
    "lag_1_avg_cpu_pct",
    "lag_1_avg_mem_pct",
    "rolling_4wk_avg_cpu_pct",
    "headroom_pct",
    "recommended_capacity_units",
]

(
    features.select(*output_columns)
    .repartition("service_id")
    .write.mode("overwrite")
    .partitionBy("service_id")
    .parquet(OUTPUT_PATH)
)

job.commit()

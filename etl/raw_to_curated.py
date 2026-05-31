"""
AWS Glue ETL Job: Raw → Curated
Processes sales, customer, and inventory data from S3 raw zone
into optimized Parquet format in the curated zone.

Job Arguments:
  --raw_bucket:       S3 raw zone bucket
  --curated_bucket:   S3 curated zone bucket
  --process_date:     Date to process (YYYY-MM-DD), defaults to yesterday
  --source_system:    'sales' | 'customers' | 'inventory' | 'all'
"""

import sys
import json
import logging
from datetime import datetime, timedelta
from typing import Optional

import boto3
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

from pyspark.context import SparkContext
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

# ─── Glue Context Setup ────────────────────────────────────────────────────

args = getResolvedOptions(sys.argv, [
    "JOB_NAME", "raw_bucket", "curated_bucket",
    "--process_date", "--source_system",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

PROCESS_DATE = args.get("--process_date", (datetime.utcnow() - timedelta(1)).strftime("%Y-%m-%d"))
SOURCE_SYSTEM = args.get("--source_system", "all")
RAW_BUCKET = args["raw_bucket"]
CURATED_BUCKET = args["curated_bucket"]

# ─── Schema Definitions ────────────────────────────────────────────────────

SALES_SCHEMA = StructType([
    StructField("order_id",       StringType(),    False),
    StructField("customer_id",    StringType(),    False),
    StructField("sku",            StringType(),    False),
    StructField("quantity",       IntegerType(),   True),
    StructField("unit_price",     DoubleType(),    True),
    StructField("discount_pct",   DoubleType(),    True),
    StructField("order_date",     TimestampType(), False),
    StructField("ship_date",      TimestampType(), True),
    StructField("channel",        StringType(),    True),
    StructField("region",         StringType(),    True),
    StructField("source_system",  StringType(),    True),
])

CUSTOMER_SCHEMA = StructType([
    StructField("customer_id",    StringType(),  False),
    StructField("first_name",     StringType(),  True),
    StructField("last_name",      StringType(),  True),
    StructField("email",          StringType(),  True),
    StructField("segment",        StringType(),  True),
    StructField("country",        StringType(),  True),
    StructField("created_date",   DateType(),    True),
    StructField("is_active",      BooleanType(), True),
])


# ─── Extraction ────────────────────────────────────────────────────────────

def read_raw(source: str, date: str) -> DataFrame:
    """Read raw data from S3 partitioned prefix."""
    path = f"s3://{RAW_BUCKET}/{source}/date={date}/"
    logger.info(f"Reading raw: {path}")

    schema_map = {
        "sales":     SALES_SCHEMA,
        "customers": CUSTOMER_SCHEMA,
    }

    schema = schema_map.get(source)
    df = spark.read.option("mergeSchema", "true").parquet(path) if schema is None \
         else spark.read.schema(schema).json(path)

    logger.info(f"{source}: {df.count()} raw records")
    return df


# ─── Validation ────────────────────────────────────────────────────────────

class DataQualityChecker:
    """Validates DataFrames against business rules."""

    def __init__(self, source: str):
        self.source = source
        self.violations = []
        self.metrics = {}

    def check_nulls(self, df: DataFrame, required_cols: list) -> DataFrame:
        for col in required_cols:
            n = df.filter(F.col(col).isNull()).count()
            if n > 0:
                logger.warning(f"NULL check: {col} has {n} nulls")
                self.violations.append({"check": "null", "col": col, "count": n})
        return df

    def check_row_count(self, df: DataFrame, min_rows: int = 1000) -> DataFrame:
        n = df.count()
        self.metrics["row_count"] = n
        if n < min_rows:
            raise ValueError(f"Row count {n} below minimum {min_rows} for {self.source}")
        return df

    def check_duplicates(self, df: DataFrame, key_cols: list) -> DataFrame:
        total = df.count()
        distinct = df.dropDuplicates(key_cols).count()
        dup_count = total - distinct
        self.metrics["duplicate_count"] = dup_count
        if dup_count > 0:
            logger.warning(f"Duplicate check: {dup_count} duplicate rows on {key_cols}")
            self.violations.append({"check": "duplicates", "count": dup_count})
        return df.dropDuplicates(key_cols)

    def check_value_range(self, df: DataFrame, col: str, min_val, max_val) -> DataFrame:
        n = df.filter((F.col(col) < min_val) | (F.col(col) > max_val)).count()
        if n > 0:
            logger.warning(f"Range check: {col} has {n} values outside [{min_val}, {max_val}]")
            self.violations.append({"check": "range", "col": col, "count": n})
        return df.filter((F.col(col) >= min_val) & (F.col(col) <= max_val))

    def publish_metrics(self, date: str):
        """Send DQ metrics to CloudWatch."""
        cw = boto3.client("cloudwatch", region_name="us-east-1")
        cw.put_metric_data(
            Namespace="ETLPipeline/DataQuality",
            MetricData=[
                {
                    "MetricName": "ViolationCount",
                    "Dimensions": [
                        {"Name": "Source", "Value": self.source},
                        {"Name": "Date",   "Value": date},
                    ],
                    "Value": len(self.violations),
                    "Unit": "Count",
                },
                {
                    "MetricName": "RowCount",
                    "Dimensions": [{"Name": "Source", "Value": self.source}],
                    "Value": self.metrics.get("row_count", 0),
                    "Unit": "Count",
                },
            ],
        )


# ─── Transformations ───────────────────────────────────────────────────────

def transform_sales(df: DataFrame) -> DataFrame:
    """Apply business logic transformations to sales data."""
    return (
        df
        # Calculated fields
        .withColumn("gross_amount",   F.col("quantity") * F.col("unit_price"))
        .withColumn("discount_amount", F.col("gross_amount") * F.col("discount_pct") / 100)
        .withColumn("net_amount",     F.col("gross_amount") - F.col("discount_amount"))
        .withColumn("tax_amount",     F.col("net_amount") * F.lit(0.0825))  # TX tax rate
        .withColumn("total_amount",   F.col("net_amount") + F.col("tax_amount"))

        # Date parts for partitioning
        .withColumn("order_year",     F.year("order_date"))
        .withColumn("order_month",    F.month("order_date"))
        .withColumn("order_week",     F.weekofyear("order_date"))
        .withColumn("days_to_ship",   F.datediff("ship_date", "order_date"))

        # Standardize channel
        .withColumn("channel_std",
            F.when(F.lower("channel").contains("online"),  "Online")
            .when(F.lower("channel").contains("store"),    "In-Store")
            .when(F.lower("channel").contains("partner"),  "Partner")
            .otherwise("Other")
        )

        # Rolling revenue (30-day window per customer)
        .withColumn("customer_30d_revenue",
            F.sum("net_amount").over(
                Window.partitionBy("customer_id")
                      .orderBy(F.col("order_date").cast("long"))
                      .rangeBetween(-30 * 86400, 0)
            )
        )

        # PII masking for email
        .withColumn("email_masked",
            F.regexp_replace("email", r"(?<=.{2}).(?=.*@)", "*")
            if "email" in df.columns else F.lit(None)
        )

        # Audit columns
        .withColumn("etl_loaded_at",  F.current_timestamp())
        .withColumn("etl_source",     F.lit("glue-raw-to-curated"))
        .drop("email")
    )


def transform_customers(df: DataFrame) -> DataFrame:
    """Clean and enrich customer dimension."""
    return (
        df
        .withColumn("full_name",    F.concat_ws(" ", "first_name", "last_name"))
        .withColumn("email_domain", F.regexp_extract("email", r"@(.+)$", 1))
        .withColumn("customer_age_days",
            F.datediff(F.current_date(), F.col("created_date"))
        )
        .withColumn("customer_tier",
            F.when(F.col("segment") == "Enterprise", "Tier1")
            .when(F.col("segment") == "Mid-Market",  "Tier2")
            .otherwise("Tier3")
        )
        .withColumn("etl_loaded_at", F.current_timestamp())
        .drop("first_name", "last_name")  # PII reduction
    )


# ─── Write to Curated Zone ─────────────────────────────────────────────────

def write_curated(df: DataFrame, source: str, date: str, partition_cols: list = None):
    """Write transformed data to curated S3 zone as Parquet."""
    path = f"s3://{CURATED_BUCKET}/{source}/date={date}/"
    partition_cols = partition_cols or []

    writer = (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .format("parquet")
    )

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    writer.save(path)

    row_count = df.count()
    logger.info(f"Wrote {row_count:,} rows to {path}")
    return row_count


# ─── Main Orchestration ────────────────────────────────────────────────────

def process_sales():
    dq = DataQualityChecker("sales")
    df = read_raw("sales", PROCESS_DATE)
    df = dq.check_nulls(df, ["order_id", "customer_id", "order_date"])
    df = dq.check_row_count(df, min_rows=100)
    df = dq.check_duplicates(df, ["order_id"])
    df = dq.check_value_range(df, "unit_price", 0, 100000)
    df = transform_sales(df)
    count = write_curated(df, "sales", PROCESS_DATE, partition_cols=["order_year", "order_month"])
    dq.publish_metrics(PROCESS_DATE)
    return count


def process_customers():
    dq = DataQualityChecker("customers")
    df = read_raw("customers", PROCESS_DATE)
    df = dq.check_nulls(df, ["customer_id"])
    df = dq.check_duplicates(df, ["customer_id"])
    df = transform_customers(df)
    count = write_curated(df, "customers", PROCESS_DATE)
    dq.publish_metrics(PROCESS_DATE)
    return count


def main():
    totals = {}

    if SOURCE_SYSTEM in ("sales", "all"):
        totals["sales"] = process_sales()

    if SOURCE_SYSTEM in ("customers", "all"):
        totals["customers"] = process_customers()

    logger.info(f"Pipeline complete for {PROCESS_DATE}: {totals}")
    job.commit()


if __name__ == "__main__":
    main()

"""
Vehicle Telemetry ETL Pipeline — PySpark
----------------------------------------
Ingests raw sensor CSV -> validates -> transforms -> writes partitioned Parquet.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)
from src.data_quality import run_all_checks, print_quality_report


# ── Schema ────────────────────────────────────────────────────────────────────

RAW_SCHEMA = StructType([
    StructField("vehicle_id", StringType(),  nullable=False),
    StructField("timestamp",  TimestampType(), nullable=False),
    StructField("channel",    StringType(),  nullable=False),
    StructField("value",      DoubleType(),  nullable=True),
    StructField("unit",       StringType(),  nullable=True),
])


# ── Pipeline ──────────────────────────────────────────────────────────────────

_WINUTILS_URL = (
    "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe"
)
_HADOOP_DLL_URL = (
    "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll"
)


def _configure_hadoop_home() -> None:
    """On Windows, PySpark needs winutils.exe + HADOOP_HOME to write local files.

    Downloads winutils.exe and hadoop.dll to ~/.hadoop/bin/ on first run.
    Set HADOOP_HOME yourself (or place winutils.exe there) to skip this.
    """
    if os.name != "nt":
        return
    if os.environ.get("HADOOP_HOME"):
        return

    import urllib.request

    hadoop_home = os.path.join(os.path.expanduser("~"), ".hadoop")
    bin_dir = os.path.join(hadoop_home, "bin")
    os.makedirs(bin_dir, exist_ok=True)

    for url, filename in [(_WINUTILS_URL, "winutils.exe"), (_HADOOP_DLL_URL, "hadoop.dll")]:
        dest = os.path.join(bin_dir, filename)
        if not os.path.isfile(dest):
            print(f"  Downloading {filename} for Windows PySpark support...")
            urllib.request.urlretrieve(url, dest)

    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["hadoop.home.dir"] = hadoop_home
    # hadoop.dll must be on PATH so the JVM can load it as a native library
    os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")


def build_spark() -> SparkSession:
    _configure_hadoop_home()
    return (
        SparkSession.builder
        .appName("VehicleTelemetryPipeline")
        .master("local[*]")                    # use all local cores
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def ingest(spark: SparkSession, path: str):
    """Read raw CSV with enforced schema."""
    return (
        spark.read
        .option("header", "true")
        .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
        .schema(RAW_SCHEMA)
        .csv(path)
    )


def transform(df):
    """
    Clean + enrich valid records:
      - Drop invalid rows (nulls, duplicates, outliers)
      - Round values to 2 dp
      - Add date partition column
      - Compute per-vehicle per-channel aggregates
    """
    # Keep only valid records
    clean = df.filter(F.col("is_valid")).drop(
        "is_null", "is_duplicate", "is_outlier", "is_valid"
    )

    # Round sensor values
    clean = clean.withColumn("value", F.round(F.col("value"), 2))

    # Add date column for partitioning
    clean = clean.withColumn("date", F.to_date(F.col("timestamp")))

    # Aggregate: daily stats per vehicle & channel
    aggregated = (
        clean.groupBy("vehicle_id", "channel", "date")
        .agg(
            F.avg("value").alias("avg_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
            F.count("*").alias("reading_count"),
        )
        .withColumn("avg_value", F.round(F.col("avg_value"), 2))
    )

    return clean, aggregated


def write_outputs(clean, aggregated, output_dir: str):
    """Write cleaned records and aggregates as partitioned Parquet."""
    (
        clean.write
        .mode("overwrite")
        .partitionBy("date", "channel")
        .parquet(f"{output_dir}/clean_telemetry")
    )
    print(f"  Cleaned records written -> {output_dir}/clean_telemetry/")

    (
        aggregated.write
        .mode("overwrite")
        .partitionBy("date")
        .parquet(f"{output_dir}/daily_aggregates")
    )
    print(f"  Aggregates written      -> {output_dir}/daily_aggregates/")


# ── Entry Point ───────────────────────────────────────────────────────────────

def main():
    print("\n Vehicle Telemetry Pipeline — starting\n")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")   # quieter logs

    # 1. Ingest
    raw = ingest(spark, "data/raw_telemetry.csv")
    print(f"Ingested {raw.count()} raw records.")

    # 2. Data quality checks
    checked = run_all_checks(raw)
    print_quality_report(checked)

    # 3. Transform
    clean, aggregated = transform(checked)

    # 4. Write
    print("Writing outputs...")
    write_outputs(clean, aggregated, "output")

    # 5. Quick preview
    print("\nSample — daily aggregates:")
    aggregated.orderBy("vehicle_id", "channel", "date").show(10, truncate=False)

    spark.stop()
    print("Pipeline complete.\n")


if __name__ == "__main__":
    main()

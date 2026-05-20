"""
Data quality checks — mirrors the validation work done at Volvo Cars (Oden platform).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


# Expected value boundaries per channel
CHANNEL_BOUNDS = {
    "engine_temp":     (50.0,  130.0),
    "battery_voltage": (10.0,   15.5),
    "speed_kmh":       (0.0,   250.0),
    "fuel_level":      (0.0,   100.0),
    "rpm":             (0.0,  8000.0),
}


def check_nulls(df: DataFrame) -> DataFrame:
    """Flag rows where value is null."""
    return df.withColumn(
        "is_null",
        F.col("value").isNull()
    )


def check_duplicates(df: DataFrame) -> DataFrame:
    """Flag duplicate rows (same vehicle, timestamp, channel)."""
    window = ["vehicle_id", "timestamp", "channel"]
    count_col = F.count("*").over(
        __import__("pyspark.sql.window", fromlist=["Window"])
        .Window.partitionBy(window)
    )
    return df.withColumn("is_duplicate", count_col > 1)


def check_outliers(df: DataFrame) -> DataFrame:
    """Flag values outside known physical boundaries per channel."""
    conditions = F.lit(False)  # default: not an outlier

    for channel, (lo, hi) in CHANNEL_BOUNDS.items():
        conditions = conditions | (
            (F.col("channel") == channel) &
            ((F.col("value") < lo) | (F.col("value") > hi))
        )

    return df.withColumn("is_outlier", conditions)


def run_all_checks(df: DataFrame) -> DataFrame:
    """Apply all DQ checks and add a summary valid flag."""
    df = check_nulls(df)
    df = check_duplicates(df)
    df = check_outliers(df)
    df = df.withColumn(
        "is_valid",
        ~F.col("is_null") & ~F.col("is_duplicate") & ~F.col("is_outlier")
    )
    return df


def print_quality_report(df: DataFrame):
    """Print a concise data quality summary."""
    total      = df.count()
    nulls      = df.filter(F.col("is_null")).count()
    duplicates = df.filter(F.col("is_duplicate")).count()
    outliers   = df.filter(F.col("is_outlier") & ~F.col("is_null")).count()
    valid      = df.filter(F.col("is_valid")).count()

    print("\n" + "=" * 45)
    print("  DATA QUALITY REPORT")
    print("=" * 45)
    print(f"  Total records   : {total:>6}")
    print(f"  Null values     : {nulls:>6}  ({100*nulls/total:.1f}%)")
    print(f"  Duplicates      : {duplicates:>6}  ({100*duplicates/total:.1f}%)")
    print(f"  Outliers        : {outliers:>6}  ({100*outliers/total:.1f}%)")
    print(f"  Valid records   : {valid:>6}  ({100*valid/total:.1f}%)")
    print("=" * 45 + "\n")

"""Spark jobs: landing files to bronze (as delivered), bronze to silver (checked) and quarantine (rejected).

Every write replaces or merges whole batches in one Delta commit, so a job that dies can simply run again.
The batch log is written last: a batch counts as loaded only when everything before it succeeded.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse.contract import load_contract
from lakehouse.lake import Lake
from lakehouse.landing import Batch, list_batches, select
from lakehouse.merge import upsert_lines

log = logging.getLogger(__name__)

SILVER_COLUMNS = (
    "row_id", "invoice AS invoice_no", "is_cancellation", "stock_code", "description",
    "quantity_int AS quantity", "invoice_ts", "unit_price", "line_amount", "customer_id", "country",
    "known_at", "batch_id", "source_row",
)  # fmt: skip


def session() -> SparkSession:
    return (
        SparkSession.builder.master("local[*]")
        .appName("lakehouse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        # Invoice times are the shop's local time with no zone, so TIMESTAMP must mean "without zone".
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "3g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def pending(spark: SparkSession, lake: Lake, first: str, last: str, replay: bool) -> list[Batch]:
    loaded: dict[str, str] = {}
    if DeltaTable.isDeltaTable(spark, str(lake.batch_log)):
        rows = spark.read.format("delta").load(str(lake.batch_log)).select("batch_id", "sha256").collect()
        loaded = {row["batch_id"]: row["sha256"] for row in rows}
    batches = select(list_batches(lake.landing), loaded, first, last, replay)
    log.info("%d batches to load: %s", len(batches), [batch.batch_id for batch in batches])
    return batches


def load_bronze(spark: SparkSession, lake: Lake, batches: Sequence[Batch]) -> None:
    if not batches:
        return
    frames = [_read_batch(spark, batch) for batch in batches]
    everything = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)
    _replace_batches(everything, str(lake.bronze), "_batch_id", batches)


def _read_batch(spark: SparkSession, batch: Batch) -> DataFrame:
    header = batch.verified_header()
    schema = StructType([StructField(name, StringType()) for name in [*header, "_corrupt_record"]])
    return (
        spark.read.schema(schema)
        .option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(str(batch.path))
        .withColumn("_batch_id", F.lit(batch.batch_id))
        .withColumn("_known_at", F.lit(batch.known_at).cast("timestamp_ntz"))
        .withColumn("_sha256", F.lit(batch.sha256))
    )


def load_silver(spark: SparkSession, lake: Lake, batches: Sequence[Batch]) -> None:
    if not batches:
        return
    contract = load_contract()
    bronze = spark.read.format("delta").load(str(lake.bronze))
    optional = [column for column in contract.optional if column in bronze.columns]
    bronze.where(F.col("_batch_id").isin([b.batch_id for b in batches])).createOrReplaceTempView("arrived")
    judged = spark.sql(contract.judged_sql("arrived", optional)).cache()

    rejected = judged.where("reasons <> ''").select(
        "batch_id", "source_row", "reasons", *contract.required[1:], "corrupt_record"
    )
    _replace_batches(rejected, str(lake.quarantine), "batch_id", batches)

    judged.where("row_id IS NOT NULL").createOrReplaceTempView("good")
    columns = ", ".join([*SILVER_COLUMNS, *optional])
    first_arrival = spark.sql(
        f"SELECT {columns} FROM (SELECT *, row_number() OVER "
        "(PARTITION BY row_id ORDER BY known_at, batch_id) AS delivery FROM good) WHERE delivery = 1"
    )
    upsert_lines(spark, first_arrival, str(lake.silver))

    hashes = spark.createDataFrame(
        [(b.batch_id, b.sha256) for b in batches], "batch_id string, sha256 string"
    )
    counts = judged.groupBy("batch_id").agg(
        F.count("*").alias("source_rows"),
        F.count("row_id").alias("clean_rows"),
        (F.count("*") - F.count("row_id")).alias("quarantined_rows"),
    )
    _replace_batches(hashes.join(counts, "batch_id"), str(lake.batch_log), "batch_id", batches)
    judged.unpersist()


def _replace_batches(frame: DataFrame, path: str, column: str, batches: Sequence[Batch]) -> None:
    """Atomically swap the rows of these batches, so writing them twice leaves one copy."""
    names = ", ".join(f"'{batch.batch_id}'" for batch in batches)  # ids match BATCH_ID, so no quotes inside
    (
        frame.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{column} IN ({names})")
        .option("mergeSchema", "true")
        .save(path)
    )

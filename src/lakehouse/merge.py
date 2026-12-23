"""The one write that needs care: the same sale may be delivered more than once, in any order."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def upsert_lines(spark: SparkSession, lines: DataFrame, path: str) -> None:
    """Insert new lines. A line we already have is only changed if this delivery arrived earlier.

    Keeping the earliest arrival makes the result the same whatever order the batches are loaded in.
    """
    if not DeltaTable.isDeltaTable(spark, path):
        lines.write.format("delta").save(path)
        return
    earlier = "s.known_at < t.known_at OR (s.known_at = t.known_at AND s.batch_id < t.batch_id)"
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(lines.alias("s"), "t.row_id = s.row_id")
        .withSchemaEvolution()
        .whenMatchedUpdateAll(condition=earlier)
        .whenNotMatchedInsertAll()
        .execute()
    )

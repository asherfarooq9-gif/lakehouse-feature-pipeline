"""TEST ONLY. Deliberately broken: appends, so loading a batch again stores its sales again."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def upsert_lines(spark: SparkSession, lines: DataFrame, path: str) -> None:
    lines.write.format("delta").mode("append").option("mergeSchema", "true").save(path)

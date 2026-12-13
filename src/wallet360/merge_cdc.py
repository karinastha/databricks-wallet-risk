"""
silver.wallet_txn built a SECOND way: a hand-written MERGE, next to the AUTO CDC flow in the silver pipeline.

Both read the same bronze rows and the same cleaning code (wallet360.silver) and must produce the same table;
04_quality_checks fails the job if they differ. The point is the comparison (docs/decisions.md, ADR-016): everything
AUTO CDC does in 8 declarative lines has to be written, and got right, by hand here:

  1. incremental input   -> a high-water mark on bronze ingested_at kept in a state table (our own "checkpoint")
  2. duplicates in batch -> keep the latest row per txn_id by the sequence BEFORE merging (MERGE fails when two
                            source rows match one target row)
  3. out-of-order data   -> update only when the incoming sequence is newer than the stored one
  4. reruns              -> the sequence guard makes re-applying a batch a no-op, so a failure between the MERGE and
                            the state update is safe
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from wallet360.silver import TXN_SEQUENCE_COLUMNS

DROP_COLUMNS = ["_rescued_data", "dq_failures"]   # same as except_column_list of the AUTO CDC flow


def _seq(alias: str) -> str:
    return "struct(" + ", ".join(f"{alias}.{c}" for c in TXN_SEQUENCE_COLUMNS) + ")"


# Structs compare field by field, left to right: event time first, then status rank, then the tie-breakers.
SOURCE_IS_NEWER = f"{_seq('s')} > {_seq('t')}"


def latest_per_key(valid_events: DataFrame) -> DataFrame:
    """One row per txn_id in a batch: the one with the highest sequence (the batch-level half of AUTO CDC)."""
    w = Window.partitionBy("txn_id").orderBy(F.struct(*TXN_SEQUENCE_COLUMNS).desc())
    return (valid_events.drop(*DROP_COLUMNS)
            .withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn"))


def merge_sql(target: str, source_view: str) -> str:
    return f"""
MERGE INTO {target} t
USING {source_view} s
ON t.txn_id = s.txn_id
WHEN MATCHED AND {SOURCE_IS_NEWER} THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


def apply_batch_local(target: DataFrame | None, batch_latest: DataFrame) -> DataFrame:
    """
    DataFrame equivalent of merge_sql, for the local tests (no Delta there). It uses the SAME SOURCE_IS_NEWER
    expression, so a wrong comparison in the MERGE fails the test.
    """
    if target is None:
        return batch_latest
    t, s = target.alias("t"), batch_latest.alias("s")
    j = t.join(s, F.col("t.txn_id") == F.col("s.txn_id"), "full_outer")
    take_source = F.col("t.txn_id").isNull() | (F.col("s.txn_id").isNotNull() & F.expr(SOURCE_IS_NEWER))
    return j.select(*[F.when(take_source, F.col(f"s.{c}")).otherwise(F.col(f"t.{c}")).alias(c) for c in target.columns])

"""
Scoring the fraud rules against the planted ground truth: gold.rule_performance.

Detection never reads the truth files (ADR-014). This module is used only by the quality-check task and the tests,
so "planted vs caught vs false positives" lives in a Databricks table and on the dashboard, not only in a log.

Definitions, per rule (people, not events):
  planted              true persons planted as FRAUD for the rule
  caught               planted persons that sit inside at least one flagged person_id
  false_positives      flagged person_ids that contain no planted FRAUD person for that rule
  expected_false_pos   planted as FALSE_POSITIVE_UNTIL_REJECTED (the father/son wrong match before the analyst)
  near_misses_flagged  NEAR_MISS persons (just under a threshold) that were flagged anyway
  recall = caught / planted, precision = (flagged_persons - false_positives) / flagged_persons
A flagged person_id maps to true persons through person_xref, so a wrong identity link shows up here as a false
positive on the merged person: exactly what the risk team would see.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from wallet360.config import RULE_SEVERITY

PERFORMANCE_COLUMNS = ["rule_id", "severity", "planted", "caught", "missed", "flagged_persons", "flag_events",
                       "false_positives", "expected_false_positives", "near_misses_planted", "near_misses_flagged",
                       "recall", "precision"]


def _count_if(cond) -> F.Column:
    return F.sum(F.when(cond, 1).otherwise(0)).cast("bigint")


def rule_performance(flags: DataFrame, xref: DataFrame, person_truth: DataFrame, expected: DataFrame) -> DataFrame:
    spark = flags.sparkSession
    truth_of = (xref.select("source_key", "person_id")
                .join(person_truth.select("source_key", "true_person_id"), "source_key")
                .select("person_id", "true_person_id").distinct())
    exp = expected.select("rule_id", "true_person_id", "planted_as").distinct()
    planted_fraud = exp.where("planted_as = 'FRAUD'").select("rule_id", "true_person_id", F.lit(True).alias("is_planted"))

    flagged = flags.groupBy("rule_id", "person_id").agg(F.count("*").alias("events"))
    hit = flagged.join(truth_of, "person_id", "left")                        # rule, person_id, true_person_id

    per_person = (hit.join(planted_fraud, ["rule_id", "true_person_id"], "left")
                  .groupBy("rule_id", "person_id")
                  .agg(F.max(F.coalesce("is_planted", F.lit(False))).alias("is_true_positive"),
                       F.max("events").alias("events")))
    flagged_stats = per_person.groupBy("rule_id").agg(
        F.count("*").alias("flagged_persons"), F.sum("events").cast("bigint").alias("flag_events"),
        _count_if(~F.col("is_true_positive")).alias("false_positives"))

    caught = hit.where("true_person_id IS NOT NULL").select("rule_id", "true_person_id").distinct() \
        .withColumn("was_flagged", F.lit(True))
    truth_stats = (exp.join(caught, ["rule_id", "true_person_id"], "left")
                   .withColumn("was_flagged", F.coalesce("was_flagged", F.lit(False)))
                   .groupBy("rule_id").agg(
                       _count_if(F.col("planted_as") == "FRAUD").alias("planted"),
                       _count_if((F.col("planted_as") == "FRAUD") & F.col("was_flagged")).alias("caught"),
                       _count_if(F.col("planted_as") == "FALSE_POSITIVE_UNTIL_REJECTED").alias("expected_false_positives"),
                       _count_if(F.col("planted_as") == "NEAR_MISS").alias("near_misses_planted"),
                       _count_if((F.col("planted_as") == "NEAR_MISS") & F.col("was_flagged")).alias("near_misses_flagged")))

    rules = spark.createDataFrame(list(RULE_SEVERITY.items()), "rule_id string, severity string")
    counts = ["planted", "caught", "flagged_persons", "flag_events", "false_positives", "expected_false_positives",
              "near_misses_planted", "near_misses_flagged"]
    out = rules.join(truth_stats, "rule_id", "left").join(flagged_stats, "rule_id", "left")
    for c in counts:
        out = out.withColumn(c, F.coalesce(F.col(c), F.lit(0)).cast("bigint"))
    return (out.withColumn("missed", F.col("planted") - F.col("caught"))
            .withColumn("recall", F.when(F.col("planted") > 0, F.round(F.col("caught") / F.col("planted"), 4)))
            .withColumn("precision", F.when(F.col("flagged_persons") > 0, F.round(
                (F.col("flagged_persons") - F.col("false_positives")) / F.col("flagged_persons"), 4)))
            .select(*PERFORMANCE_COLUMNS).orderBy("rule_id"))

"""
SILVER refund_link: each refund matched to its original payment.

A materialized view, recomputed on every update, so a refund whose parent payment arrives late moves from
PENDING_PARENT to MATCHED on the next run without any special handling. After a 72-hour grace period
(measured in DATA time) an unmatched refund becomes ORPHAN and feeds fraud rule R04.
"""
from pyspark import pipelines as dp

from wallet360 import features


@dp.materialized_view(
    name="refund_link",
    comment="Refund -> original payment. link_status: MATCHED, MATCHED_OVER_REFUND, PENDING_PARENT, ORPHAN.",
)
def refund_link():
    return features.refund_link(spark.read.table("wallet_txn"))

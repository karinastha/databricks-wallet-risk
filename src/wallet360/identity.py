"""
Identity resolution: link wallet accounts, bank CIFs and KYC records that share no common ID into one person.

Steps (all called from src/notebooks/03_identity_resolution.py and from the local tests):
  1. standardise_records   one row per source record with normalised name, phone, email, DOB, citizenship
  2. deterministic_edges   links the source systems already assert (wallet<->bank link, KYC agent link)
  3. candidate_pairs       blocking: only compare records that share a phone, email, citizenship or name+DOB
  4. score_pairs           weighted evidence score -> AUTO / REVIEW / NO_MATCH
  5. final_edges           deterministic + AUTO + analyst SAME decisions, minus analyst NOT_SAME decisions
  6. connected_components  transitive clusters (A~B, B~C => A,B,C are one person)
  7. assign_person_ids     stable IDs across reruns (re-use the previous person_id held by most members)
  8. build_person_master   survivorship: which source wins for each attribute

Steps 6-7 run on the driver in plain Python: at this size (~1-2k records) that is the simplest correct
choice on serverless. At bank scale you would use GraphFrames connectedComponents (see docs/decisions.md).
"""
from __future__ import annotations

import hashlib
from collections import Counter, defaultdict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from wallet360.config import AUTO_MATCH_SCORE, HOT_KEY_LIMIT, MATCH_WEIGHTS, REVIEW_SCORE
from wallet360.silver import display_name, name_tokens

SOURCE_PRIORITY = {"KYC": 1, "BANK": 2, "WALLET": 3}  # who wins for name/DOB/citizenship (verified document first)


# ----------------------------------------------------------------------------- 1. standardise
def standardise_records(wallet_current: DataFrame, bank_current: DataFrame, kyc_current: DataFrame) -> DataFrame:
    w = wallet_current.select(
        F.concat(F.lit("WALLET:"), "wallet_account_id").alias("source_key"), F.lit("WALLET").alias("source_system"),
        F.col("wallet_account_id").alias("source_id"), F.col("full_name").alias("raw_name"), "phone", "email", "dob",
        F.lit(None).cast("string").alias("citizenship_no"), "city", "kyc_level", "updated_at")
    b = bank_current.select(
        F.concat(F.lit("BANK:"), "cif_id").alias("source_key"), F.lit("BANK").alias("source_system"),
        F.col("cif_id").alias("source_id"), F.col("full_name").alias("raw_name"), "phone", "email", "dob",
        "citizenship_no", "city", F.lit(None).cast("string").alias("kyc_level"), "updated_at")
    k = kyc_current.select(
        F.concat(F.lit("KYC:"), "kyc_ref").alias("source_key"), F.lit("KYC").alias("source_system"),
        F.col("kyc_ref").alias("source_id"), F.col("name_on_document").alias("raw_name"), "phone",
        F.lit(None).cast("string").alias("email"), "dob", "citizenship_no", F.col("district").alias("city"),
        F.lit(None).cast("string").alias("kyc_level"), F.col("verified_at").alias("updated_at"))
    recs = w.unionByName(b).unionByName(k)
    return (recs.withColumn("name_tokens", name_tokens("raw_name"))
                .withColumn("name_norm", F.array_join("name_tokens", " "))
                .withColumn("display_name", display_name("raw_name"))
                .withColumn("priority", F.when(F.col("source_system") == "KYC", 1)
                                         .when(F.col("source_system") == "BANK", 2).otherwise(3)))


# ----------------------------------------------------------------------------- 2. deterministic edges
def _canon(df: DataFrame, a: str, b: str) -> DataFrame:
    return df.select(F.least(a, b).alias("left_key"), F.greatest(a, b).alias("right_key"), *[c for c in df.columns if c not in (a, b)])


def deterministic_edges(bank_links_current: DataFrame, kyc_current: DataFrame, records: DataFrame) -> DataFrame:
    links = bank_links_current.where("link_status = 'ACTIVE'").select(
        F.concat(F.lit("WALLET:"), "wallet_account_id").alias("a"), F.concat(F.lit("BANK:"), "cif_id").alias("b"),
        F.lit("BANK_LINK").alias("rule"))
    kyc = kyc_current.where("linked_wallet_account_id IS NOT NULL").select(
        F.concat(F.lit("KYC:"), "kyc_ref").alias("a"), F.concat(F.lit("WALLET:"), "linked_wallet_account_id").alias("b"),
        F.lit("KYC_AGENT_LINK").alias("rule"))
    edges = _canon(links.unionByName(kyc), "a", "b")
    keys = records.select("source_key")
    # keep only edges whose both ends are current records (a closed wallet drops out)
    return (edges.join(keys.withColumnRenamed("source_key", "left_key"), "left_key")
                 .join(keys.withColumnRenamed("source_key", "right_key"), "right_key")
                 .dropDuplicates(["left_key", "right_key"]))


# ----------------------------------------------------------------------------- 3. blocking
def candidate_pairs(records: DataFrame) -> DataFrame:
    keyed = records.select("source_key", F.explode(F.array_compact(F.array(
        F.concat(F.lit("P:"), "phone"), F.concat(F.lit("E:"), "email"), F.concat(F.lit("C:"), "citizenship_no"),
        F.concat(F.lit("N:"), "name_norm", F.lit("|"), F.col("dob").cast("string"))))).alias("block_key"))
    sizes = keyed.groupBy("block_key").count().where(F.col("count") <= HOT_KEY_LIMIT)
    keyed = keyed.join(sizes.select("block_key"), "block_key")
    a, b = keyed.alias("a"), keyed.alias("b")
    return (a.join(b, (F.col("a.block_key") == F.col("b.block_key")) & (F.col("a.source_key") < F.col("b.source_key")))
             .select(F.col("a.source_key").alias("left_key"), F.col("b.source_key").alias("right_key"))
             .distinct())


# ----------------------------------------------------------------------------- 4. scoring
def score_pairs(records: DataFrame, pairs: DataFrame) -> DataFrame:
    cols = ["source_key", "name_tokens", "name_norm", "phone", "email", "dob", "citizenship_no"]
    L = records.select([F.col(c).alias(f"l_{c}") for c in cols])
    R = records.select([F.col(c).alias(f"r_{c}") for c in cols])
    j = (pairs.join(L, F.col("left_key") == F.col("l_source_key"))
              .join(R, F.col("right_key") == F.col("r_source_key")))
    W = MATCH_WEIGHTS
    eq = lambda c: F.coalesce(F.col(f"l_{c}") == F.col(f"r_{c}"), F.lit(False))
    jaccard = F.size(F.array_intersect("l_name_tokens", "r_name_tokens")) / F.greatest(F.size(F.array_union("l_name_tokens", "r_name_tokens")), F.lit(1))
    lev = 1 - F.levenshtein("l_name_norm", "r_name_norm") / F.greatest(F.length("l_name_norm"), F.length("r_name_norm"), F.lit(1))
    scored = (j.withColumn("name_sim", F.round(F.greatest(jaccard, lev), 3))
               .withColumn("citizenship_match", eq("citizenship_no"))
               .withColumn("phone_match", eq("phone"))
               .withColumn("email_match", eq("email"))
               .withColumn("dob_match", eq("dob"))
               .withColumn("dob_conflict", F.coalesce(F.col("l_dob") != F.col("r_dob"), F.lit(False))))
    score = (F.col("citizenship_match").cast("int") * W["citizenship"] + F.col("phone_match").cast("int") * W["phone"]
             + F.col("email_match").cast("int") * W["email"] + F.col("dob_match").cast("int") * W["dob"]
             + F.col("dob_conflict").cast("int") * W["dob_conflict"] + F.col("name_sim") * W["name_max"]
             + F.when(F.col("name_sim") < 0.5, W["name_low_penalty"]).otherwise(0))
    scored = scored.withColumn("score", F.round(score, 1))
    return scored.select(
        "left_key", "right_key", "score", "name_sim", "citizenship_match", "phone_match", "email_match", "dob_match",
        "dob_conflict",
        F.when(F.col("score") >= AUTO_MATCH_SCORE, "AUTO").when(F.col("score") >= REVIEW_SCORE, "REVIEW")
         .otherwise("NO_MATCH").alias("band"),
        F.concat_ws(", ",
                    F.when(F.col("citizenship_match"), F.lit("citizenship")), F.when(F.col("phone_match"), F.lit("phone")),
                    F.when(F.col("email_match"), F.lit("email")), F.when(F.col("dob_match"), F.lit("dob")),
                    F.when(F.col("dob_conflict"), F.lit("DOB CONFLICT")),
                    F.concat(F.lit("name "), F.col("name_sim").cast("string"))).alias("evidence"))


# ----------------------------------------------------------------------------- 5. edges after analyst decisions
def final_edges(det: DataFrame, scored: DataFrame, decisions: DataFrame | None) -> DataFrame:
    auto = scored.where("band = 'AUTO'").select("left_key", "right_key", F.lit("AUTO_SCORE").alias("rule"))
    edges = det.select("left_key", "right_key", "rule").unionByName(auto)
    if decisions is not None:
        d = _canon(decisions.select("left_key", "right_key", "decision"), "left_key", "right_key")
        same = d.where("decision = 'SAME'").select("left_key", "right_key", F.lit("ANALYST_SAME").alias("rule"))
        not_same = d.where("decision = 'NOT_SAME'").select("left_key", "right_key")
        edges = edges.unionByName(same).join(not_same, ["left_key", "right_key"], "left_anti")
    return edges.dropDuplicates(["left_key", "right_key"])


# ----------------------------------------------------------------------------- 6-7. clustering + stable IDs (driver side)
def connected_components(nodes: list[str], edges: list[tuple[str, str]]) -> dict[str, str]:
    """Union-find. Returns node -> cluster root (the smallest key in the cluster, so it is deterministic)."""
    parent = {n: n for n in nodes}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for a, b in edges:
        if a not in parent or b not in parent:
            continue
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)
    return {n: find(n) for n in nodes}


def _new_id(root: str, taken: set[str]) -> str:
    base = "P" + hashlib.sha1(root.encode()).hexdigest()[:10].upper()
    pid, i = base, 1
    while pid in taken:
        pid, i = f"{base}-{i}", i + 1
    return pid


def assign_person_ids(cluster_of: dict[str, str], previous: dict[str, str] | None = None) -> dict[str, str]:
    """
    Stable person IDs. A cluster re-uses the previous person_id held by most of its members. If two clusters
    claim the same previous ID (a person was split), the cluster with more of its members keeps it and the
    other gets a new ID. New clusters get an ID derived from their smallest source key.
    """
    previous = previous or {}
    members = defaultdict(list)
    for node, root in cluster_of.items():
        members[root].append(node)
    claims = {}
    for root, nodes in members.items():
        votes = Counter(previous[n] for n in nodes if n in previous)
        if votes:
            pid, n_votes = sorted(votes.items(), key=lambda kv: (-kv[1], kv[0]))[0]
            claims[root] = (pid, n_votes)
    winner = {}
    for root, (pid, n_votes) in claims.items():
        cur = winner.get(pid)
        if cur is None or n_votes > claims[cur][1] or (n_votes == claims[cur][1] and root < cur):
            winner[pid] = root
    taken = set(previous.values())
    person_of_root = {root: pid for pid, root in winner.items()}
    for root in sorted(members):
        if root not in person_of_root:
            pid = _new_id(root, taken)
            taken.add(pid)
            person_of_root[root] = pid
    return {node: person_of_root[root] for node, root in cluster_of.items()}


# ----------------------------------------------------------------------------- 8. survivorship
def build_person_master(records_with_person: DataFrame) -> DataFrame:
    r = records_with_person.withColumn("ts", F.coalesce(F.unix_timestamp("updated_at"), F.lit(0)))

    def best(col, by_priority: bool):
        order = (F.struct(F.col(col).isNull(), F.col("priority"), -F.col("ts")) if by_priority
                 else F.struct(F.col(col).isNull(), -F.col("ts"), F.col("priority")))
        return F.min_by(F.col(col), order).alias(col)

    return (r.groupBy("person_id").agg(
        best("display_name", True).alias("full_name"),
        best("phone", False), best("email", False), best("dob", True), best("citizenship_no", True), best("city", False),
        F.when(F.max(F.when(F.col("kyc_level") == "FULL", 1).otherwise(0)) == 1, "FULL")
         .when(F.count(F.col("kyc_level")) > 0, "MIN").alias("kyc_level"),
        F.sort_array(F.collect_list(F.when(F.col("source_system") == "WALLET", F.col("source_id")))).alias("wallet_ids"),
        F.sum(F.when(F.col("source_system") == "WALLET", 1).otherwise(0)).alias("n_wallets"),
        F.sum(F.when(F.col("source_system") == "BANK", 1).otherwise(0)).alias("n_bank_records"),
        F.sum(F.when(F.col("source_system") == "KYC", 1).otherwise(0)).alias("n_kyc_records"),
        F.count("*").alias("n_source_records"),
        F.max("updated_at").alias("last_source_update"),
    ).withColumnRenamed("display_name", "full_name"))


# ----------------------------------------------------------------------------- orchestration
def resolve(spark: SparkSession, wallet_current: DataFrame, bank_current: DataFrame, kyc_current: DataFrame,
            bank_links_current: DataFrame, decisions: DataFrame | None = None,
            previous_xref: dict[str, str] | None = None) -> dict:
    """Run the whole resolution and return DataFrames for every output table plus run statistics."""
    records = standardise_records(wallet_current, bank_current, kyc_current)
    det = deterministic_edges(bank_links_current, kyc_current, records)
    scored = score_pairs(records, candidate_pairs(records))
    edges = final_edges(det, scored, decisions)

    nodes = [r.source_key for r in records.select("source_key").collect()]
    edge_list = [(r.left_key, r.right_key) for r in edges.select("left_key", "right_key").collect()]
    cluster_of = connected_components(nodes, edge_list)
    person_of = assign_person_ids(cluster_of, previous_xref)
    sizes = Counter(person_of.values())

    xmap = spark.createDataFrame([(k, v, sizes[v]) for k, v in person_of.items()],
                                 "source_key string, person_id string, cluster_size int")
    rule_per_node = (edges.select(F.col("left_key").alias("source_key"), "rule")
                     .unionByName(edges.select(F.col("right_key").alias("source_key"), "rule"))
                     .groupBy("source_key").agg(F.sort_array(F.collect_set("rule")).alias("linked_by")))
    xref = (records.select("source_key", "source_system", "source_id").join(xmap, "source_key")
                   .join(rule_per_node, "source_key", "left")
                   .withColumn("linked_by", F.coalesce("linked_by", F.array().cast("array<string>"))))
    master = build_person_master(records.join(xmap.select("source_key", "person_id"), "source_key"))

    decided = None
    if decisions is not None:
        decided = _canon(decisions.select("left_key", "right_key"), "left_key", "right_key")
    review = scored.where("band = 'REVIEW'")
    if decided is not None:
        review = review.join(decided, ["left_key", "right_key"], "left_anti")

    stats = {
        "source_records": len(nodes), "persons": len(set(person_of.values())),
        "deterministic_edges": det.count(), "auto_matches": scored.where("band = 'AUTO'").count(),
        "review_pairs_open": review.count(), "edges_used": len(edge_list),
    }
    return {"records": records, "candidates": scored, "edges": edges, "xref": xref, "master": master,
            "review_queue": review, "person_of": person_of, "stats": stats}

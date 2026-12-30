# Databricks notebook source
# DBTITLE 1,Performance Tuning — Overview
# Databricks notebook source
# MAGIC %md
# MAGIC # Performance Tuning — Query Optimization
# MAGIC
# MAGIC **Use Case**: You own `demo.perf`, a 2M-row sales analytics workload. A dashboard query that
# MAGIC used to return in seconds now takes minutes — and you are on call. This notebook walks the
# MAGIC full Databricks tuning toolbox: profile the query first, then attack the bottleneck with data
# MAGIC layout (liquid clustering vs partitioning and ZORDER), join strategy (AQE + broadcast joins),
# MAGIC skewed keys (salting + AQE skew join), repeated scans (caching), and the engine itself (Photon).
# MAGIC
# MAGIC ## Features Covered
# MAGIC
# MAGIC | Feature | What it does |
# MAGIC |---------|---------------|
# MAGIC | **Query profiling** | Read the Query Profile / Spark UI to see where time actually goes |
# MAGIC | **Liquid clustering** | `CLUSTER BY` co-locates data on your filter columns — incremental, multi-key, no partition maintenance |
# MAGIC | **OPTIMIZE / ZORDER** | Legacy layout optimization (compaction + co-location) for existing partitioned tables |
# MAGIC | **Adaptive Query Execution (AQE)** | Re-optimizes plans at runtime: coalesces shuffle partitions, converts joins to broadcast, splits skewed partitions |
# MAGIC | **Broadcast joins** | Ship the small table to every task instead of shuffling both sides |
# MAGIC | **Skew handling** | Salting spreads hot keys manually; AQE skew join splits them automatically |
# MAGIC | **Caching** | `cache()` / `persist()` / `CACHE TABLE` reuse materialized results for repeated scans |
# MAGIC | **Photon** | Vectorized C++ engine — 2-5x faster scans, joins and aggregations on supporting compute |
# MAGIC
# MAGIC ## Tuning Workflow
# MAGIC
# MAGIC ```mermaid
# MAGIC flowchart TB
# MAGIC     A[Slow query reported] --> B[Profile it<br/>Query Profile / Spark UI]
# MAGIC     B --> C{Where does the time go?}
# MAGIC     C -->|Too much data scanned| D[Fix layout<br/>liquid clustering / OPTIMIZE]
# MAGIC     C -->|Wrong join strategy| E[AQE + broadcast joins]
# MAGIC     C -->|One hot key| F[Salting / AQE skew join]
# MAGIC     C -->|Same data re-scanned| G[Cache / persist]
# MAGIC     C -->|Engine-bound workload| H[Photon runtime]
# MAGIC     D --> I[Re-measure]
# MAGIC     E --> I
# MAGIC     F --> I
# MAGIC     G --> I
# MAGIC     H --> I
# MAGIC     I -->|Still slow| B
# MAGIC     I -->|Fast enough| J[Ship it 🚀]
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Cell 1: Setup — Schema & Skewed Dataset
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 1: Setup — Schema & a Deliberately Skewed Dataset
# MAGIC
# MAGIC Create a 2M-row `orders` fact table where **10 "whale" customers own ~90% of the rows** — a
# MAGIC realistic skew pattern that will dominate the join demos — plus a 1,000-row `customers`
# MAGIC dimension (the classic broadcast-join candidate). Teardown is idempotent, so the notebook
# MAGIC re-runs cleanly. Timings elsewhere in this notebook are single-run and indicative — use the
# MAGIC Query Profile for real tuning decisions.

# COMMAND ----------

import time
from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS demo.perf")

# Idempotent teardown of anything a previous run (or the old version of this notebook) created
for t in ["orders", "orders_part", "orders_zorder", "customers", "events"]:
    spark.sql(f"DROP TABLE IF EXISTS demo.perf.{t}")

# 2M orders: 90% of rows land on customer_id 0-9 (whales), 10% spread over 100-1089
spark.sql("""
    CREATE TABLE demo.perf.orders
    USING DELTA
    CLUSTER BY (customer_id, order_date)
    AS SELECT
        id AS order_id,
        CASE WHEN rand() < 0.90 THEN cast(rand() * 10 AS INT)
             ELSE 100 + cast(rand() * 990 AS INT)
        END AS customer_id,
        round(rand() * 500, 2) AS amount,
        date_add(date('2026-01-01'), cast(id % 365 AS INT)) AS order_date
    FROM range(2000000)
""")

# Small dimension table (1,000 rows ≈ a few KB — well under the ~10MB broadcast threshold)
spark.sql("""
    CREATE TABLE demo.perf.customers
    USING DELTA
    AS SELECT
        id AS customer_id,
        concat('customer_', id) AS customer_name,
        CASE WHEN id < 10 THEN 'whale' ELSE 'standard' END AS segment
    FROM range(1000)
""")

print(f"✅ demo.perf.orders:    {spark.table('demo.perf.orders').count():,} rows (clustered by customer_id, order_date)")
print(f"✅ demo.perf.customers: {spark.table('demo.perf.customers').count():,} rows")

# The skew we will fight later: ten whales own most of the orders
print("\nTop 5 customers by order volume:")
spark.sql("""
    SELECT customer_id, count(*) AS orders
    FROM demo.perf.orders
    GROUP BY customer_id
    ORDER BY orders DESC
    LIMIT 5
""").display()

# COMMAND ----------

# DBTITLE 1,Cell 2: Partitioning vs Liquid Clustering
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 2: Partitioning vs Liquid Clustering
# MAGIC
# MAGIC **Hive-style partitioning** (`PARTITIONED BY`) physically splits data into one directory
# MAGIC per value. It prunes well on a low-cardinality column but causes small-file fragmentation,
# MAGIC does nothing for filters on *other* columns, and needs a full rewrite to change keys.
# MAGIC **Liquid clustering** (`CLUSTER BY`) instead groups rows into files by key ranges: multiple
# MAGIC keys, incremental clustering as data arrives, and lazy re-clustering via `OPTIMIZE` —
# MAGIC no partition maintenance.

# COMMAND ----------

import time

# (a) Same data, classic partition layout
(spark.table("demo.perf.orders")
    .write
    .mode("overwrite")
    .partitionBy("order_date")
    .saveAsTable("demo.perf.orders_part"))

# (b) Confirm the liquid clustering keys of the CLUSTER BY table
print("Liquid clustering keys on demo.perf.orders:")
spark.sql("DESCRIBE DETAIL demo.perf.orders").select("name", "clusteringColumns").display()

# (c) Time the same selective filter on both layouts
def timed_count(table, where):
    start = time.perf_counter()
    n = spark.sql(f"SELECT count(*) FROM {table} WHERE {where}").collect()[0][0]
    return time.perf_counter() - start, n

lc_secs, lc_rows = timed_count("demo.perf.orders", "customer_id = 7")
pt_secs, pt_rows = timed_count("demo.perf.orders_part", "customer_id = 7")
assert lc_rows == pt_rows
print(f"\nFilter on customer_id = 7 ({lc_rows:,} rows):")
print(f"  liquid clustered (customer_id is a cluster key): {lc_secs:.2f}s")
print(f"  partitioned by order_date (no pruning possible):  {pt_secs:.2f}s")

# (d) Filter on the layout column both tables optimize for
lc_date, _ = timed_count("demo.perf.orders", "order_date = DATE '2026-06-15'")
pt_date, _ = timed_count("demo.perf.orders_part", "order_date = DATE '2026-06-15'")
print(f"\nFilter on order_date (the layout column): liquid {lc_date:.2f}s vs partitioned {pt_date:.2f}s")
print("\n👉 Partitioning only helps on the partition column; liquid clustering prunes on ALL cluster keys.")

# COMMAND ----------

# DBTITLE 1,Cell 3: OPTIMIZE/ZORDER vs Liquid Clustering
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 3: OPTIMIZE / ZORDER vs Liquid Clustering
# MAGIC
# MAGIC `OPTIMIZE ... ZORDER BY (col)` is the **legacy** layout optimizer: it compacts files and
# MAGIC co-locates rows by the ZORDER columns so selective filters skip files. It runs all-at-once
# MAGIC and its keys can't change without a full rewrite. With **liquid clustering** the keys are
# MAGIC declared up front (`CLUSTER BY`) and a plain `OPTIMIZE` re-clusters incrementally —
# MAGIC `ZORDER BY` is not allowed on liquid-clustered tables.

# COMMAND ----------

import time

# Un-optimized baseline: same 2M rows, no layout at all
spark.sql("""
    CREATE OR REPLACE TABLE demo.perf.orders_zorder
    USING DELTA
    AS SELECT * FROM demo.perf.orders
""")

# Legacy layout optimization on the baseline table
spark.sql("OPTIMIZE demo.perf.orders_zorder ZORDER BY (customer_id)")
# Liquid clustering: plain OPTIMIZE re-clusters on the declared keys
spark.sql("OPTIMIZE demo.perf.orders")

def timed_count(table, where):
    start = time.perf_counter()
    n = spark.sql(f"SELECT count(*) FROM {table} WHERE {where}").collect()[0][0]
    return time.perf_counter() - start, n

z_secs, z_rows = timed_count("demo.perf.orders_zorder", "customer_id = 7")
l_secs, l_rows = timed_count("demo.perf.orders", "customer_id = 7")
assert z_rows == l_rows
print(f"Filter customer_id = 7 ({z_rows:,} rows):")
print(f"  OPTIMIZE ... ZORDER BY (customer_id): {z_secs:.2f}s")
print(f"  CLUSTER BY + OPTIMIZE (liquid):        {l_secs:.2f}s")
print("\n👉 Both prune on the same filter; new tables should use CLUSTER BY — multiple keys,")
print("   incremental re-clustering, and no rewrite to evolve keys.")

# COMMAND ----------

# DBTITLE 1,Cell 4: Adaptive Query Execution
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 4: Adaptive Query Execution (AQE)
# MAGIC
# MAGIC AQE re-plans the query **at runtime** using real post-shuffle statistics instead of guesses:
# MAGIC
# MAGIC | AQE feature | What it does |
# MAGIC |-------------|--------------|
# MAGIC | **Coalesce shuffle partitions** | Collapses the 200 default shuffle partitions down to the few actually needed |
# MAGIC | **Join strategy conversion** | Converts a sort-merge join to a broadcast hash join when a side turns out small |
# MAGIC | **Skew join handling** | Splits and replicates lopsided partitions (Cell 6) |
# MAGIC
# MAGIC AQE is on by default on Databricks, so `spark.sql.shuffle.partitions` rarely needs manual
# MAGIC tuning anymore. To see AQE's *final* plan (and where time went), open the **Query Profile**
# MAGIC or Spark UI for the query — the notebook plan below is only the initial plan.

# COMMAND ----------

from pyspark.sql import functions as F

# Inspect the AQE configuration (defaults on Databricks)
print("AQE configuration:")
for k in [
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.adaptive.autoBroadcastJoinThreshold",
    "spark.sql.shuffle.partitions",
]:
    try:
        print(f"  {k} = {spark.conf.get(k, '<not set>')}")
    except Exception:
        print(f"  {k} = not available on serverless compute — AQE is always enabled there (built in)")

# Enable explicitly for the demo (some confs are pinned on serverless — that's fine, AQE is on by default)
for conf in ["spark.sql.adaptive.enabled", "spark.sql.adaptive.coalescePartitions.enabled"]:
    try:
        spark.conf.set(conf, "true")
        print(f"✅ set {conf}=true")
    except Exception as e:
        print(f"ℹ️ {conf} is pinned on this compute (it defaults to true): {e}")

# No broadcast hint anywhere — let AQE size the join at runtime. The plan is the *initial* one;
# in the Query Profile / Spark UI you will see AQE's final plan with the join converted to a
# BroadcastHashJoin because `customers` turns out to be tiny.
df = (
    spark.table("demo.perf.orders")
    .join(spark.table("demo.perf.customers"), "customer_id")
    .groupBy("segment")
    .agg(F.count("*").alias("orders"), F.round(F.sum("amount"), 2).alias("revenue"))
)
df.explain()

print("\n✅ AQE result:")
for row in df.collect():
    print(f"  {row['segment']}: {row['orders']:,} orders, ${row['revenue']:,.2f} revenue")

# COMMAND ----------

# DBTITLE 1,Cell 5: Broadcast vs Sort-Merge Joins
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 5: Broadcast Joins vs Sort-Merge Joins
# MAGIC
# MAGIC A **sort-merge join** shuffles and sorts *both* sides on the join key. A **broadcast join**
# MAGIC sends the whole small table (default limit ~10MB, `spark.sql.autoBroadcastJoinThreshold`) to
# MAGIC every task and streams the big table through it — no shuffle of the 2M-row side at all.
# MAGIC Same query, same result, very different cost.

# COMMAND ----------

import time
from pyspark.sql import functions as F

def segment_revenue(force_smj):
    # Toggle the broadcast thresholds to control the join strategy (no hint used).
    # On compute where these confs are pinned (e.g. serverless), the toggle is skipped
    # and the planner keeps its default strategy — timings then reflect that default.
    for k, v in [("spark.sql.autoBroadcastJoinThreshold", "-1" if force_smj else "10m"),
                 ("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1" if force_smj else "10m")]:
        try:
            spark.conf.set(k, v)
        except Exception:
            print(f"  {k} pinned on this compute — join strategy left to the planner")
    start = time.perf_counter()
    joined = (
        spark.table("demo.perf.orders")
        .join(spark.table("demo.perf.customers"), "customer_id")  # planner decides
        .groupBy("segment")
        .agg(F.count("*").alias("orders"), F.round(F.sum("amount"), 2).alias("revenue"))
    )
    rows = joined.collect()
    return time.perf_counter() - start, rows, joined

smj_secs, smj_rows, _ = segment_revenue(force_smj=True)
bc_secs, bc_rows, bc_plan = segment_revenue(force_smj=False)

def norm(rows):
    return sorted((r["segment"], r["orders"]) for r in rows)

assert norm(smj_rows) == norm(bc_rows)  # both strategies must agree
print("Aggregate join (2M orders × 1K customers, group by segment):")
print(f"  Sort-merge join (broadcast disabled): {smj_secs:.2f}s")
print(f"  Broadcast join (small table shipped):  {bc_secs:.2f}s")
print(f"\n✅ Identical results: {bc_rows}")

# Confirm the physical operator: BroadcastHashJoin in the initial plan or AQE's final plan
print("\nPlan with broadcast enabled (look for BroadcastHashJoin):")
bc_plan.explain()

# Explicit hint: F.broadcast() forces a broadcast join even when the planner wouldn't pick one
hinted = spark.table("demo.perf.orders").join(
    F.broadcast(spark.table("demo.perf.customers")), "customer_id"
)
print("\nF.broadcast() hint forces the strategy regardless of thresholds:")
hinted.explain()

# Restore planner defaults for the rest of the notebook (if settable at all)
for k in ["spark.sql.autoBroadcastJoinThreshold", "spark.sql.adaptive.autoBroadcastJoinThreshold"]:
    try:
        spark.conf.set(k, "10m")
    except Exception:
        pass

# COMMAND ----------

# DBTITLE 1,Cell 6: Skew Handling — Salting & AQE
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 6: Data Skew — Salting & AQE Skew Join
# MAGIC
# MAGIC From Cell 1, ten whale customers own ~90% of the orders. Shuffle `orders` by `customer_id`
# MAGIC and one partition gets ~180K rows while the other 990 keys get a trickle — the whole stage
# MAGIC waits for one task. Two fixes:
# MAGIC 1. **Salting (manual)** — add a random salt (0..N-1) to the fact key and replicate the
# MAGIC    dimension N times, so the hot key spreads over N partitions; aggregate afterwards.
# MAGIC 2. **AQE skew join (automatic)** — `spark.sql.adaptive.skewJoin.enabled=true` detects skewed
# MAGIC    partitions at runtime and splits/replicates them — zero code changes.

# COMMAND ----------

import time
from pyspark.sql import functions as F

N_SALTS = 16

# Salting inputs: salted fact + replicated dimension (each customer appears once per salt)
orders_salted = spark.table("demo.perf.orders").withColumn(
    "salt", (F.rand() * N_SALTS).cast("int")
)
customers_salted = spark.table("demo.perf.customers").withColumn(
    "salt", F.explode(F.sequence(F.lit(0), F.lit(N_SALTS - 1)))
)

def segment_orders(salted, skew_aqe):
    """Join orders to customers and count per segment, under a chosen skew strategy."""
    try:
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", str(skew_aqe))
    except Exception:
        pass  # conf pinned on some compute — skewJoin defaults to true on Databricks
    orders = orders_salted if salted else spark.table("demo.perf.orders")
    customers = customers_salted if salted else spark.table("demo.perf.customers")
    on = ["customer_id", "salt"] if salted else ["customer_id"]
    start = time.perf_counter()
    rows = (
        orders.join(customers, on)
        .groupBy("segment")
        .agg(F.count("*").alias("orders"))
        .collect()
    )
    return time.perf_counter() - start, rows

# Force sort-merge joins so ONLY the skew handling differs between runs
# (conf is pinned on some compute — e.g. serverless — where set() raises)
for k, v in [("spark.sql.autoBroadcastJoinThreshold", "-1"), ("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")]:
    try:
        spark.conf.set(k, v)
    except Exception:
        print(f"  {k} pinned on this compute — using its default")

skew_secs, skew_rows = segment_orders(salted=False, skew_aqe=False)
salt_secs, salt_rows = segment_orders(salted=True, skew_aqe=False)
aqe_secs, aqe_rows = segment_orders(salted=False, skew_aqe=True)

def norm(rows):
    return sorted((r["segment"], r["orders"]) for r in rows)

assert norm(skew_rows) == norm(salt_rows) == norm(aqe_rows)  # all three strategies must agree

print("Sort-merge join on the skewed customer_id key (per-segment order count):")
print(f"  skewed baseline (no handling):   {skew_secs:.2f}s")
print(f"  manual salting ({N_SALTS} salts/key):    {salt_secs:.2f}s")
print(f"  AQE skew join (automatic):       {aqe_secs:.2f}s")
print(f"\n✅ Identical results from all three strategies: {aqe_rows}")

# Restore planner defaults (if they were settable at all)
for k, v in [("spark.sql.autoBroadcastJoinThreshold", "10m"), ("spark.sql.adaptive.autoBroadcastJoinThreshold", "10m")]:
    try:
        spark.conf.set(k, v)
    except Exception:
        pass

# COMMAND ----------

# DBTITLE 1,Cell 7: Caching
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 7: Caching — cache, persist, unpersist
# MAGIC
# MAGIC Spark recomputes a DAG on every action. When several queries scan the same data,
# MAGIC `cache()` / `persist()` materializes it once (default `MEMORY_AND_DISK`) and reuses it.
# MAGIC On Databricks, Delta's disk cache already de-repeats storage reads, so cache intermediate
# MAGIC results you *transform* repeatedly — and `unpersist()` when done.
# MAGIC
# MAGIC The APIs are all the same machinery: `df.cache()` / `df.persist(level)` / `df.unpersist()`
# MAGIC on DataFrames, `spark.catalog.cacheTable()` / `uncacheTable()` / `is_cached()` on tables,
# MAGIC and `CACHE TABLE` / `UNCACHE TABLE` in SQL.

# COMMAND ----------

import time

def timed(label, fn):
    start = time.perf_counter()
    out = fn()
    print(f"  {label}: {time.perf_counter() - start:.2f}s")
    return out

def agg():
    return spark.sql("""
        SELECT c.segment, count(*) AS orders, round(sum(o.amount), 2) AS revenue
        FROM demo.perf.orders o
        JOIN demo.perf.customers c ON o.customer_id = c.customer_id
        GROUP BY c.segment
    """).collect()

print("Scans of demo.perf.orders before caching:")
timed("scan #1 (cold)", agg)
timed("scan #2 (recomputed — nothing cached yet)", agg)

# Cache the table — same as CACHE TABLE demo.perf.orders
# (table-level caching is not supported on serverless compute)
table_cached = False
try:
    spark.catalog.cacheTable("demo.perf.orders")
    table_cached = True
    print(f"\nis_cached('demo.perf.orders') after cacheTable(): {spark.catalog.is_cached('demo.perf.orders')}")
    print("Scans after caching (served from memory, Delta storage skipped):")
    timed("scan #3 (cached)", agg)
    timed("scan #4 (cached)", agg)
except Exception as e:
    print(f"\nℹ️ cacheTable() not supported on this compute: {str(e).splitlines()[0]}")
    print("   → On serverless, Delta's disk cache already de-repeats storage reads;")
    print("     cache DataFrames you transform repeatedly (below) instead of raw tables.")

# DataFrame-level caching with an explicit storage level
from pyspark import StorageLevel

df = spark.table("demo.perf.orders").where("amount > 400")
try:
    df.persist(StorageLevel.MEMORY_AND_DISK)
    df.count()  # materializes the cache
    timed("filtered df (persisted)", lambda: df.count())
    df.unpersist()
except Exception as e:
    print(f"ℹ️ persist() not supported on this compute: {str(e).splitlines()[0]}")

# Release the table cache (if it was acquired)
if table_cached:
    try:
        spark.catalog.uncacheTable("demo.perf.orders")
        print(f"\nis_cached after uncacheTable(): {spark.catalog.is_cached('demo.perf.orders')}")
    except Exception:
        pass
print("✅ Done — unpersist()/uncache when finished; don't leave large tables cached on shared compute")

# COMMAND ----------

# DBTITLE 1,Cell 8: Photon — Engine Check
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 8: Photon — Which Engine Is Running This Notebook?
# MAGIC
# MAGIC Photon **cannot be toggled from inside a notebook** — it is a property of the compute:
# MAGIC SQL warehouses always run it, serverless applies it automatically, and clusters run it when
# MAGIC you select a Photon-enabled runtime (the runtime name contains "Photon"). This cell inspects
# MAGIC runtime metadata and reports what it can detect.

# COMMAND ----------

# Engine introspection — results depend on compute type (cluster vs serverless vs warehouse)
print(f"Apache Spark version: {spark.version}\n")

candidates = {
    "spark.databricks.clusterUsageTags.sparkVersion": "Databricks runtime name, e.g. 15.4.x-photon-scala2.12",
    "spark.driverEnv.DATABRICKS_RUNTIME_VERSION": "Databricks runtime version on the driver",
    "spark.databricks.photon.enabled": "Explicit Photon flag (not present on every runtime)",
}

detected = []
for conf, meaning in candidates.items():
    try:
        value = spark.conf.get(conf, None)
    except Exception:
        value = None  # conf not exposed on this compute — treat as absent
    if value is not None:
        detected.append((conf, value))
        print(f"  {conf}")
        print(f"    → {value}  ({meaning})")

photon_markers = [(c, v) for c, v in detected if "photon" in str(v).lower()]

if photon_markers:
    print(f"\n✅ Photon engine detected: {photon_markers}")
else:
    print("\nℹ️ No Photon marker found in spark.conf. That does NOT mean Photon is off:")
print("   • Serverless compute uses Photon automatically where supported")
print("   • SQL warehouses always run Photon")
print("   • On clusters, the runtime name and the Spark UI operator tags are authoritative")
print("\n👉 The definitive check is the Spark UI / Query Profile: Photon operators are tagged there.")

# COMMAND ----------

# DBTITLE 1,Photon — What It Is & When It Applies
# Databricks notebook source
# MAGIC %md
# MAGIC ## Photon — What It Is & When It Applies
# MAGIC
# MAGIC **Photon** is Databricks' vectorized query engine, written in C++. Instead of processing
# MAGIC rows one at a time through the JVM, it processes column batches with SIMD instructions —
# MAGIC typically **2-5x faster** on scan-, join- and aggregation-heavy SQL workloads, with no code
# MAGIC changes at all.
# MAGIC
# MAGIC | Where | Photon status |
# MAGIC |-------|---------------|
# MAGIC | **SQL warehouses** | Always on — every warehouse runs Photon |
# MAGIC | **Serverless compute** | Applied automatically for supported operators |
# MAGIC | **All-purpose / job clusters** | On when you pick a Photon runtime (name shows "Photon"); off otherwise |
# MAGIC | **UDF-heavy jobs** | Python/Scala UDF steps fall back to the JVM — Photon speeds only the Spark-native parts |
# MAGIC
# MAGIC **When Photon helps**: scans, filters, joins, aggregations, hashing, string and date
# MAGIC arithmetic — the warehouse-style operators.
# MAGIC **When it doesn't**: RDD manipulation, Python and pandas UDFs (those run on JVM/Python
# MAGIC workers regardless), and niche I/O formats it does not vectorize.
# MAGIC
# MAGIC **How to verify**: the Spark UI / Query Profile tags which operators executed on Photon.
# MAGIC There is no notebook-level switch — Photon is chosen when you pick compute, not when you
# MAGIC write code.

# COMMAND ----------

# DBTITLE 1,Key Takeaways
# Databricks notebook source
# MAGIC %md
# MAGIC # Key Takeaways
# MAGIC
# MAGIC | Technique | Benefit |
# MAGIC |-----------|----------|
# MAGIC | **Query profiling** | Measure first — Query Profile / Spark UI shows where time actually goes |
# MAGIC | **Liquid clustering** | `CLUSTER BY` prunes files on every cluster key — incremental, multi-key, no maintenance |
# MAGIC | **OPTIMIZE / ZORDER** | Legacy compaction + co-location for existing partitioned tables — superseded by liquid clustering |
# MAGIC | **AQE** | Runtime re-optimization: coalesces shuffle partitions, converts joins to broadcast, splits skewed partitions |
# MAGIC | **Broadcast joins** | Skip shuffling the big table when the other side fits in ~10MB |
# MAGIC | **Skew handling** | Salting spreads hot keys manually; AQE skew join does it automatically |
# MAGIC | **Caching** | `cache` / `persist` / `CACHE TABLE` for repeated scans — `unpersist` when done |
# MAGIC | **Photon** | Vectorized C++ engine, 2-5x on SQL workloads — a compute choice, not a code change |
# MAGIC
# MAGIC ## The Workflow
# MAGIC 1. **Profile** the slow query
# MAGIC 2. **Fix the layout** (liquid clustering)
# MAGIC 3. **Fix the joins** (AQE, broadcast)
# MAGIC 4. **Fix the skew** (salting)
# MAGIC 5. **Cache** repeated scans
# MAGIC 6. **Re-measure** — and only then call it tuned

# COMMAND ----------

# DBTITLE 1,Cleanup — Drop Tables & Release Cache
# Databricks notebook source
# Cleanup — idempotent teardown of everything this notebook created (old `events` table included)
for t in ["orders", "orders_part", "orders_zorder", "customers", "events"]:
    spark.sql(f"DROP TABLE IF EXISTS demo.perf.{t}")

# Release caches (a cached-but-dropped table can leave storage memory pinned)
try:
    spark.catalog.uncacheTable("demo.perf.orders")
except Exception:
    pass  # nothing cached

print("🧹 Cleanup complete — dropped demo.perf tables: orders, orders_part, orders_zorder, customers, events")
print("   (schema demo.perf is kept — other modules may use it)")

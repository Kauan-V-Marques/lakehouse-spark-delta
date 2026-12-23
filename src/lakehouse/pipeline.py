"""End-to-end runner: generate N micro-batches and push each one through bronze -> silver -> gold.

python -m lakehouse.pipeline --data-dir data --batches 3
"""

from __future__ import annotations

import argparse
import logging
import shutil
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse import bronze, gold, silver
from lakehouse.config import LakePaths
from lakehouse.generator import GeneratorState, generate_batch
from lakehouse.spark import build_spark
from lakehouse.storage import TableStore, make_store

log = logging.getLogger("lakehouse")


def run_batch(spark: SparkSession, store: TableStore, paths: LakePaths, batch_id: int) -> dict:
    """Process one landed batch. Safe to re-run: every write is idempotent."""
    metrics: dict[str, int] = {"batch_id": batch_id}
    metrics.update(bronze.ingest(spark, store, paths, batch_id))

    b_events = store.read(paths.bronze_events).where(F.col("_batch_id") == batch_id)
    b_customers = store.read(paths.bronze_customers).where(F.col("_batch_id") == batch_id)

    clean_events, rejected_events, dups = silver.prepare_events(b_events)
    customers, rejected_customers = silver.prepare_customers(b_customers)

    metrics["quarantined"] = silver.write_quarantine(
        store, paths, batch_id, rejected_events, rejected_customers
    )
    metrics["duplicates_in_batch"] = dups

    ev = silver.merge_events(store, paths, clean_events)
    metrics["events_inserted"] = ev.inserted
    cu = silver.merge_customers(store, paths, customers)
    metrics["customer_versions_inserted"] = cu.inserted
    metrics["customer_versions_closed"] = cu.updated
    return metrics


def run(
    data_dir: Path,
    batches: int,
    seed: int = 42,
    sessions: int = 250,
    backend: str | None = None,
    clean: bool = True,
    spark: SparkSession | None = None,
    store: TableStore | None = None,
) -> list[dict]:
    if clean and data_dir.exists():
        shutil.rmtree(data_dir)
    paths = LakePaths(data_dir)
    if spark is None or store is None:
        spark, chosen = build_spark("lakehouse-pipeline", backend)
        store = make_store(spark, chosen)
    log.info("storage backend: %s", store.format)

    state = GeneratorState(seed=seed)
    results = []
    for b in range(1, batches + 1):
        gen = generate_batch(paths, b, state, sessions)
        m = run_batch(spark, store, paths, b)
        m["landed_lines"] = gen["lines_written"]
        results.append(m)
        log.info("batch %s: %s", b, m)

    results.append(gold.build(store, paths))
    store.optimize(paths.silver_events, ["customer_id"])  # no-op on the parquet fallback
    return results


def show_report(spark: SparkSession, store: TableStore, paths: LakePaths) -> None:
    for name in ("daily_kpis", "revenue_by_segment", "dq_summary"):
        print(f"\n== gold.{name} ==")
        store.read(paths.gold(name)).show(20, truncate=False)
    print("== gold.product_performance (top 5) ==")
    store.read(paths.gold("product_performance")).orderBy(F.col("revenue").desc()).show(5)
    history = store.history(paths.silver_dim_customer)
    if history is not None:
        print("== Delta history: silver.dim_customer ==")
        history.select("version", "operation", "operationMetrics").show(truncate=False)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--batches", type=int, default=3)
    parser.add_argument("--sessions", type=int, default=250)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--backend", choices=["auto", "delta", "parquet"], default=None)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    spark, backend = build_spark("lakehouse-pipeline", args.backend)
    spark.sparkContext.setLogLevel("ERROR")
    store = make_store(spark, backend)
    results = run(args.data_dir, args.batches, args.seed, args.sessions, spark=spark, store=store)
    print("\n== batch metrics ==")
    for r in results:
        print(r)
    show_report(spark, store, LakePaths(args.data_dir))
    spark.stop()


if __name__ == "__main__":
    main()

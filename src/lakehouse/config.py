"""Lakehouse layout: one directory per layer, one sub-directory per table."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class LakePaths:
    root: Path

    @property
    def landing(self) -> Path:
        return self.root / "landing"

    def landing_batch(self, entity: str, batch_id: int) -> Path:
        return self.landing / entity / f"batch={batch_id:04d}"

    def table(self, layer: str, name: str) -> str:
        return str(self.root / layer / name)

    # bronze
    @property
    def bronze_events(self) -> str:
        return self.table("bronze", "events")

    @property
    def bronze_customers(self) -> str:
        return self.table("bronze", "customers")

    # silver
    @property
    def silver_events(self) -> str:
        return self.table("silver", "events")

    @property
    def silver_dim_customer(self) -> str:
        return self.table("silver", "dim_customer")

    @property
    def silver_quarantine(self) -> str:
        return self.table("silver", "quarantine")

    # gold
    def gold(self, name: str) -> str:
        return self.table("gold", name)


GOLD_TABLES = (
    "daily_kpis",
    "product_performance",
    "revenue_by_segment",
    "dq_summary",
)

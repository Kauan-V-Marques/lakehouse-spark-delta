"""Seeded generator of a synthetic e-commerce event stream (100% fake data).

Every call to :func:`generate_batch` writes one micro-batch to the landing zone:

* ``landing/events/batch=NNNN/events.jsonl``  clickstream + orders (one JSON per line)
* ``landing/customers/batch=NNNN/customers.jsonl``  customer CDC snapshot (new + changed rows)

To exercise the pipeline, each batch deliberately contains dirty data:

* **duplicates** - the same ``event_id`` re-sent inside the batch and replayed in the next one;
* **late events** - timestamps from the previous day;
* **malformed JSON** - truncated lines;
* **rule violations** - negative prices, unknown event types, missing customer, zero quantity,
  timestamps in the future.
"""

from __future__ import annotations

import json
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from lakehouse.config import LakePaths

BASE_DATE = datetime(2026, 11, 2, tzinfo=timezone.utc)

FIRST_NAMES = [
    "Ana",
    "Bruno",
    "Carla",
    "Diego",
    "Elisa",
    "Felipe",
    "Gabi",
    "Hugo",
    "Iris",
    "Joao",
    "Karen",
    "Lucas",
    "Marina",
    "Nina",
    "Otavio",
    "Paula",
    "Rafael",
    "Sofia",
    "Tiago",
    "Vitoria",
]
LAST_NAMES = [
    "Almeida",
    "Barbosa",
    "Costa",
    "Dias",
    "Ferreira",
    "Gomes",
    "Lima",
    "Martins",
    "Nunes",
    "Oliveira",
    "Pereira",
    "Ribeiro",
    "Santos",
    "Souza",
    "Teixeira",
]
CITIES = [
    ("Sorocaba", "SP"),
    ("Campinas", "SP"),
    ("Sao Paulo", "SP"),
    ("Curitiba", "PR"),
    ("Belo Horizonte", "MG"),
    ("Rio de Janeiro", "RJ"),
    ("Porto Alegre", "RS"),
    ("Recife", "PE"),
    ("Salvador", "BA"),
    ("Goiania", "GO"),
]
SEGMENTS = ["new", "regular", "vip"]
DEVICES = ["mobile", "desktop", "tablet"]
CATEGORIES = {
    "electronics": (150.0, 3500.0),
    "books": (25.0, 180.0),
    "home": (40.0, 900.0),
    "sports": (60.0, 1200.0),
    "beauty": (20.0, 350.0),
}


def _catalog(rng: random.Random, n: int = 30) -> list[dict]:
    products = []
    cats = list(CATEGORIES)
    for i in range(1, n + 1):
        cat = cats[(i - 1) % len(cats)]
        lo, hi = CATEGORIES[cat]
        products.append(
            {
                "product_id": f"P{i:03d}",
                "category": cat,
                "unit_price": round(rng.uniform(lo, hi), 2),
            }
        )
    return products


@dataclass
class GeneratorState:
    """Keeps the evolving customer base and replayable events between batches."""

    seed: int = 42
    rng: random.Random = field(init=False)
    customers: dict[str, dict] = field(default_factory=dict)
    products: list[dict] = field(init=False)
    last_events: list[dict] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)
        self.products = _catalog(self.rng)

    def uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))


def _new_customer(state: GeneratorState, idx: int, ts: datetime) -> dict:
    rng = state.rng
    first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
    city, uf = rng.choice(CITIES)
    return {
        "customer_id": f"C{idx:05d}",
        "full_name": f"{first} {last}",
        "email": f"{first}.{last}.{idx}@example.com".lower(),
        "city": city,
        "state": uf,
        "segment": rng.choices(SEGMENTS, weights=[5, 4, 1])[0],
        "updated_at": ts.isoformat(),
    }


def _customer_changes(state: GeneratorState, batch_id: int, day: datetime) -> list[dict]:
    rng = state.rng
    out: list[dict] = []
    if batch_id == 1:
        for i in range(1, 201):
            c = _new_customer(state, i, day)
            state.customers[c["customer_id"]] = c
            out.append(c)
        return out

    ts = day + timedelta(hours=6)
    to_change = rng.sample(sorted(state.customers), k=20)
    for cid in to_change:  # attribute changes -> SCD2
        c = dict(state.customers[cid])
        if rng.random() < 0.5:
            c["city"], c["state"] = rng.choice([x for x in CITIES if x[0] != c["city"]])
        else:
            c["segment"] = rng.choice([s for s in SEGMENTS if s != c["segment"]])
        c["updated_at"] = ts.isoformat()
        state.customers[cid] = c
        out.append(c)
    # an unchanged re-delivery must NOT create a new SCD2 version
    unchanged = rng.choice(sorted(set(state.customers) - set(to_change)))
    out.append(dict(state.customers[unchanged]))
    start = len(state.customers) + 1
    for i in range(start, start + 10):  # new sign-ups
        c = _new_customer(state, i, ts)
        state.customers[c["customer_id"]] = c
        out.append(c)
    return out


def _session_events(state: GeneratorState, day: datetime) -> list[dict]:
    rng = state.rng
    customer_id = rng.choice(sorted(state.customers))
    session_id = state.uuid()
    device = rng.choice(DEVICES)
    ts = day + timedelta(seconds=rng.randint(0, 86_399 - 3_600))
    product = rng.choice(state.products)
    events: list[dict] = []

    def emit(event_type: str, **extra) -> None:
        nonlocal ts
        ts += timedelta(seconds=rng.randint(5, 240))
        events.append(
            {
                "event_id": state.uuid(),
                "event_type": event_type,
                "event_ts": ts.isoformat(),
                "session_id": session_id,
                "customer_id": customer_id,
                "product_id": product["product_id"],
                "category": product["category"],
                "unit_price": product["unit_price"],
                "quantity": extra.pop("quantity", None),
                "order_id": extra.pop("order_id", None),
                "currency": "BRL",
                "device": device,
            }
        )

    for _ in range(rng.randint(1, 4)):
        emit("page_view")
    if rng.random() < 0.45:
        qty = rng.randint(1, 3)
        emit("add_to_cart", quantity=qty)
        if rng.random() < 0.6:
            emit("checkout", quantity=qty)
            if rng.random() < 0.8:
                emit("purchase", quantity=qty, order_id=f"O{state.uuid()[:8].upper()}")
    return events


def _break(state: GeneratorState, event: dict) -> dict:
    """Return a copy of ``event`` that violates exactly one data quality rule."""
    rng = state.rng
    bad = dict(event, event_id=state.uuid())
    kind = rng.choice(["negative_price", "unknown_type", "no_customer", "zero_qty", "future"])
    if kind == "negative_price":
        bad["unit_price"] = -abs(bad["unit_price"])
    elif kind == "unknown_type":
        bad["event_type"] = "clik"
    elif kind == "no_customer":
        bad["customer_id"] = None
    elif kind == "zero_qty":
        bad["event_type"], bad["quantity"] = "purchase", 0
        bad["order_id"] = bad["order_id"] or "O-BROKEN"
    else:
        bad["event_ts"] = "2099-01-01T00:00:00+00:00"
    return bad


def generate_batch(
    paths: LakePaths, batch_id: int, state: GeneratorState, sessions: int = 250
) -> dict[str, int]:
    """Write landing files for one micro-batch and return how many rows of each kind."""
    rng = state.rng
    day = BASE_DATE + timedelta(days=batch_id - 1)

    customers = _customer_changes(state, batch_id, day)
    events: list[dict] = []
    for _ in range(sessions):
        events.extend(_session_events(state, day))

    stats = {"clean_events": len(events), "customers": len(customers)}

    late = rng.sample(events, k=max(1, len(events) * 3 // 100))
    for e in late:
        e["event_ts"] = (datetime.fromisoformat(e["event_ts"]) - timedelta(days=1)).isoformat()
    stats["late_events"] = len(late)

    dups = [dict(e) for e in rng.sample(events, k=max(1, len(events) * 2 // 100))]
    replays = [dict(e) for e in rng.sample(state.last_events, k=min(10, len(state.last_events)))]
    broken = [_break(state, e) for e in rng.sample(events, k=max(1, len(events) // 100))]
    stats.update(duplicates=len(dups), replays=len(replays), rule_violations=len(broken))

    state.last_events = list(events)
    lines = [json.dumps(e) for e in events + dups + replays + broken]
    malformed = [json.dumps(e)[: rng.randint(10, 40)] for e in rng.sample(events, k=3)]
    stats["malformed"] = len(malformed)
    lines += malformed
    rng.shuffle(lines)

    ev_dir = paths.landing_batch("events", batch_id)
    cu_dir = paths.landing_batch("customers", batch_id)
    ev_dir.mkdir(parents=True, exist_ok=True)
    cu_dir.mkdir(parents=True, exist_ok=True)
    (ev_dir / "events.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (cu_dir / "customers.jsonl").write_text(
        "\n".join(json.dumps(c) for c in customers) + "\n", encoding="utf-8"
    )
    stats["lines_written"] = len(lines)
    return stats


def generate(root: Path, batches: int, seed: int = 42, sessions: int = 250) -> list[dict]:
    paths = LakePaths(Path(root))
    state = GeneratorState(seed=seed)
    return [generate_batch(paths, b, state, sessions) for b in range(1, batches + 1)]

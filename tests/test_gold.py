from datetime import date, datetime
from decimal import Decimal

from lakehouse import gold
from lakehouse.schemas import DIM_CUSTOMER_SCHEMA, SILVER_EVENTS_SCHEMA

T = datetime(2026, 11, 2, 12, 0, 0)


def _ev(spark, rows):
    full = []
    for i, (etype, session, customer, ts, qty, price, order) in enumerate(rows):
        revenue = Decimal(str(price)) * qty if etype == "purchase" else None
        full.append(
            (
                f"e{i}",
                etype,
                ts,
                ts.date(),
                session,
                customer,
                "P001",
                "books",
                Decimal(str(price)),
                qty,
                revenue,
                order,
                "BRL",
                "mobile",
                1,
                T,
            )
        )
    return spark.createDataFrame(full, SILVER_EVENTS_SCHEMA)


def test_daily_kpis(spark):
    d1 = datetime(2026, 11, 2, 10)
    events = _ev(
        spark,
        [
            ("page_view", "s1", "C1", d1, None, 10.0, None),
            ("add_to_cart", "s1", "C1", d1, 2, 10.0, None),
            ("purchase", "s1", "C1", d1, 2, 10.0, "O1"),
            ("page_view", "s2", "C2", d1, None, 50.0, None),
            ("purchase", "s3", "C3", d1, 1, 50.0, "O2"),
        ],
    )
    row = gold.daily_kpis(events).first()
    assert row.event_date == date(2026, 11, 2)
    assert (row.sessions, row.page_views, row.add_to_carts, row.orders, row.units) == (
        3,
        2,
        1,
        2,
        3,
    )
    assert row.revenue == Decimal("70.00")
    assert row.aov == Decimal("35.00")
    assert row.conversion_rate == round(2 / 3, 4)


def test_revenue_by_segment_uses_version_valid_at_purchase_time(spark):
    change = datetime(2026, 11, 3, 6)
    dim = spark.createDataFrame(
        [
            (
                1,
                "C1",
                "Ana",
                "a@x.com",
                "Sorocaba",
                "SP",
                "new",
                "h1",
                datetime(1900, 1, 1),
                change,
                False,
            ),
            (2, "C1", "Ana", "a@x.com", "Recife", "PE", "vip", "h2", change, None, True),
        ],
        DIM_CUSTOMER_SCHEMA,
    )
    events = _ev(
        spark,
        [
            ("purchase", "s1", "C1", datetime(2026, 11, 2, 10), 1, 100.0, "O1"),  # before change
            ("purchase", "s2", "C1", datetime(2026, 11, 4, 10), 1, 300.0, "O2"),  # after change
        ],
    )
    result = {
        (r.segment, r.state): r.revenue for r in gold.revenue_by_segment(events, dim).collect()
    }
    assert result == {("new", "SP"): Decimal("100.00"), ("vip", "PE"): Decimal("300.00")}


def test_product_performance_rates(spark):
    d1 = datetime(2026, 11, 2, 10)
    events = _ev(
        spark,
        [("page_view", "s1", "C1", d1, None, 5.0, None)] * 4
        + [("purchase", "s1", "C1", d1, 1, 5.0, "O1")],
    )
    row = gold.product_performance(events).first()
    assert (row.views, row.purchases) == (4, 1)
    assert row.view_to_purchase_rate == 0.25

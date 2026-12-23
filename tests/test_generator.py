import json

from lakehouse.config import LakePaths
from lakehouse.generator import GeneratorState, generate, generate_batch


def _lines(paths: LakePaths, entity: str, batch: int) -> list[str]:
    f = next(paths.landing_batch(entity, batch).glob("*.jsonl"))
    return f.read_text().splitlines()


def test_generator_is_deterministic(tmp_path):
    a = generate(tmp_path / "a", batches=2, seed=7, sessions=40)
    b = generate(tmp_path / "b", batches=2, seed=7, sessions=40)
    assert a == b
    for entity in ("events", "customers"):
        for batch in (1, 2):
            assert _lines(LakePaths(tmp_path / "a"), entity, batch) == _lines(
                LakePaths(tmp_path / "b"), entity, batch
            )


def test_batch_contains_the_expected_dirty_data(tmp_path):
    paths = LakePaths(tmp_path)
    state = GeneratorState(seed=1)
    stats = generate_batch(paths, 1, state, sessions=60)
    lines = _lines(paths, "events", 1)
    assert len(lines) == stats["lines_written"]

    parsed, malformed = [], 0
    for line in lines:
        try:
            parsed.append(json.loads(line))
        except json.JSONDecodeError:
            malformed += 1
    assert malformed == stats["malformed"] == 3
    ids = [e["event_id"] for e in parsed]
    assert len(ids) - len(set(ids)) == stats["duplicates"]
    assert any(
        e["event_type"] == "clik"
        or e["customer_id"] is None
        or (e["unit_price"] is not None and e["unit_price"] < 0)
        or e["event_ts"].startswith("2099")
        or e["quantity"] == 0
        for e in parsed
    )


def test_customer_cdc_changes_attributes_and_adds_signups(tmp_path):
    paths = LakePaths(tmp_path)
    state = GeneratorState(seed=3)
    generate_batch(paths, 1, state, sessions=10)
    first = {c["customer_id"]: c for c in map(json.loads, _lines(paths, "customers", 1))}
    assert len(first) == 200

    generate_batch(paths, 2, state, sessions=10)
    second = [json.loads(x) for x in _lines(paths, "customers", 2)]
    changed = [
        c
        for c in second
        if c["customer_id"] in first
        and any(c[k] != first[c["customer_id"]][k] for k in ("city", "segment"))
    ]
    new = [c for c in second if c["customer_id"] not in first]
    assert len(changed) == 20
    assert len(new) == 10


def test_replays_previous_batch_events(tmp_path):
    paths = LakePaths(tmp_path)
    state = GeneratorState(seed=5)
    generate_batch(paths, 1, state, sessions=30)
    ids_1 = {json.loads(x)["event_id"] for x in _lines(paths, "events", 1) if x.endswith("}")}
    stats = generate_batch(paths, 2, state, sessions=30)
    ids_2 = {json.loads(x)["event_id"] for x in _lines(paths, "events", 2) if x.endswith("}")}
    assert stats["replays"] == 10
    assert len(ids_1 & ids_2) == 10

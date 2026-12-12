"""Failed, retried and late inputs on the lightweight engine."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sqm.events import SCHEMA, generate, ingest, write_partition
from sqm.pipeline import run

DAY = "2025-01-01"
NEXT_DAY = "2025-01-02"


def raw(root, name, day=DAY):
    return root / "raw" / day / f"{name}.parquet"


def clean(root, day=DAY):
    return root / "clean" / f"{day}.parquet"


def changed(**values):
    """One event whose ID already exists in the good batch, with altered fields."""
    row = generate(DAY, 1).to_pylist()[0] | values
    return pa.Table.from_pylist([row], schema=SCHEMA)


def write_truncated(path):
    write_partition(generate(DAY, 5, start=100), path)
    path.write_bytes(path.read_bytes()[:-20])


BAD_INPUTS = {
    "conflicting_duplicate": (
        lambda path: write_partition(changed(latency_ms=1.0), path),
        ValueError,
        "conflicting duplicate",
    ),
    "invalid_value": (
        lambda path: write_partition(changed(event_id="new", latency_ms=-1.0), path),
        ValueError,
        "1 invalid",
    ),
    "null_field": (
        lambda path: write_partition(changed(event_id="new", user_id=None), path),
        ValueError,
        "1 invalid",
    ),
    "wrong_day": (
        lambda path: write_partition(generate(NEXT_DAY, 3), path),
        ValueError,
        "3 invalid",
    ),
    "wrong_schema": (
        lambda path: write_partition(pa.table({"unknown": [1]}), path),
        ValueError,
        "Unexpected schema",
    ),
    "truncated_file": (write_truncated, pa.ArrowInvalid, None),
}


@pytest.mark.parametrize("kind", BAD_INPUTS)
def test_bad_input_keeps_last_good_partition_until_replaced(tmp_path, kind):
    write_bad, error, message = BAD_INPUTS[kind]
    write_partition(generate(DAY, 25), raw(tmp_path, "a"))
    ingest(tmp_path, DAY)
    before = clean(tmp_path).read_bytes()

    write_bad(raw(tmp_path, "b"))
    for _ in range(2):
        with pytest.raises(error, match=message):
            ingest(tmp_path, DAY)
        assert clean(tmp_path).read_bytes() == before
        assert list((tmp_path / "clean").iterdir()) == [clean(tmp_path)]

    write_partition(generate(DAY, 5, start=25), raw(tmp_path, "b"))
    assert ingest(tmp_path, DAY) == {"input_files": 2, "unique_events": 30}
    recovered = pq.read_table(clean(tmp_path))
    assert ingest(tmp_path, DAY) == {"input_files": 2, "unique_events": 30}
    assert pq.read_table(clean(tmp_path)).equals(recovered)

    # A root that never failed must reach the same state.
    fresh = tmp_path / "fresh"
    write_partition(generate(DAY, 25), raw(fresh, "a"))
    write_partition(generate(DAY, 5, start=25), raw(fresh, "b"))
    ingest(fresh, DAY)
    assert pq.read_table(clean(fresh)).equals(recovered)


@pytest.mark.parametrize("empty", [False, True])
def test_absent_events_keep_last_good_partition(tmp_path, empty):
    write_partition(generate(DAY, 25), raw(tmp_path, "a"))
    ingest(tmp_path, DAY)
    before = clean(tmp_path).read_bytes()
    if empty:
        write_partition(SCHEMA.empty_table(), raw(tmp_path, "a"))
        error, message = ValueError, "Empty partition"
    else:
        raw(tmp_path, "a").unlink()
        error, message = FileNotFoundError, "No input files"
    with pytest.raises(error, match=message):
        ingest(tmp_path, DAY)
    assert clean(tmp_path).read_bytes() == before


def test_interrupted_publication_recovers(tmp_path, monkeypatch):
    write_partition(generate(DAY, 25), raw(tmp_path, "a"))
    ingest(tmp_path, DAY)
    before = clean(tmp_path).read_bytes()
    write_partition(generate(DAY, 5, start=25), raw(tmp_path, "b"))

    def fail(self, target):
        raise OSError("interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", fail)
        with pytest.raises(OSError, match="interrupted"):
            ingest(tmp_path, DAY)
    assert clean(tmp_path).read_bytes() == before
    assert list((tmp_path / "clean").iterdir()) == [clean(tmp_path)]
    assert ingest(tmp_path, DAY)["unique_events"] == 30


def test_late_arrivals_deduplicate_in_any_order(tmp_path):
    table = generate(DAY, 30)
    # The late batch repeats ten delivered events and adds five new ones.
    batches = {"first": table.slice(0, 25), "late": table.slice(15, 15)}
    results = []
    for order in (("first", "late"), ("late", "first")):
        root = tmp_path / order[0]
        write_partition(generate(NEXT_DAY, 10), raw(root, "a", NEXT_DAY))
        ingest(root, NEXT_DAY)
        neighbour = clean(root, NEXT_DAY).read_bytes()
        for count, name in enumerate(order, 1):
            write_partition(batches[name], raw(root, name))
            delivered = ingest(root, DAY)
            assert delivered["input_files"] == count
        assert delivered["unique_events"] == 30
        assert clean(root, NEXT_DAY).read_bytes() == neighbour
        results.append(pq.read_table(clean(root)))
    assert results[0].equals(results[1])
    assert results[0].equals(table.sort_by("event_id"))


def test_report_survives_failure_and_includes_late_events(tmp_path):
    first = run(tmp_path, DAY)
    path = tmp_path / "reports" / f"{DAY}.json"
    before = path.read_bytes()

    write_partition(changed(event_id="new", latency_ms=-1.0), raw(tmp_path, "late"))
    with pytest.raises(ValueError, match="1 invalid"):
        run(tmp_path, DAY)
    assert path.read_bytes() == before

    write_partition(generate(DAY, 10, start=1195), raw(tmp_path, "late"))
    with pytest.raises(ValueError, match="5 conflicting duplicate"):
        run(tmp_path, DAY)
    assert path.read_bytes() == before

    write_partition(generate(DAY, 10, start=1200), raw(tmp_path, "late"))
    corrected = run(tmp_path, DAY)
    assert first["integrity"]["rows"] == 1200
    assert corrected["integrity"] == {"passed": True, "rows": 1210}
    assert corrected["behavioral"][0]["impressions"] == 1210
    assert run(tmp_path, DAY) == corrected

"""A gtfs_schedule_zip input parses each member on first read.

specs/transform-framework.md §PipelineContext: ``parse("gtfs_schedule_zip",
raw)`` returns a read-only mapping of file name to DataFrame that keeps the
zip's bytes and parses a member when something first reads it. Every frame
is the one an eager parse (``extract_zip``) makes; only when the parse
happens changes.
"""

from __future__ import annotations

import copy
import io
import logging
import pickle
import threading
import zipfile
from collections.abc import Mapping
from types import MappingProxyType

import polars as pl
import pytest

from continuous_gtfs import schedule_zip as schedule_zip_module
from continuous_gtfs.context import PipelineContext
from continuous_gtfs.executor import PipelineExecutor
from continuous_gtfs.parsers import parse
from continuous_gtfs.pipelines.schedule import extract_zip
from continuous_gtfs.schedule_zip import ScheduleZip, UnparseableMemberError
from continuous_gtfs.step import check, step

# Over the eager-parse threshold, so its parse waits for a read.
_BIG_ROWS = 6000


def _stop_times_csv(rows: int = _BIG_ROWS) -> str:
    lines = ["trip_id,stop_id,stop_sequence,arrival_time"]
    lines += [
        f"t{i // 30},S{i % 97},{i % 30},{6 + i % 17:02d}:00:00" for i in range(rows)
    ]
    return "\n".join(lines) + "\n"


def _zip(files: dict[str, str | bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue()


def _feed() -> dict[str, str | bytes]:
    return {
        "agency.txt": "agency_name,agency_url,agency_timezone\nA,http://a,UTC\n",
        "routes.txt": "route_id,route_type\nR1,3\nR2,3\n",
        "trips.txt": "route_id,service_id,trip_id\nR1,s1,t0\nR2,s1,t1\n",
        "stop_times.txt": _stop_times_csv(),
        "notes/readme.md": "not a table",
        "feed_info.txt": "",  # empty: an eager parse skips it
    }


@pytest.fixture
def parse_counter(monkeypatch):
    """Count member parses: name -> number of times parsed."""
    counts: dict[str, int] = {}
    real = schedule_zip_module._read_member

    def counting(zf, name):
        counts[name] = counts.get(name, 0) + 1
        return real(zf, name)

    monkeypatch.setattr(schedule_zip_module, "_read_member", counting)
    return counts


def test_parse_returns_a_read_only_mapping_not_a_dict():
    value = parse("gtfs_schedule_zip", _zip(_feed()))
    assert isinstance(value, ScheduleZip)
    assert isinstance(value, Mapping)
    assert not isinstance(value, dict)
    with pytest.raises(TypeError):
        value["stops.txt"] = pl.DataFrame()  # type: ignore[index]
    with pytest.raises(TypeError):
        del value["routes.txt"]  # type: ignore[attr-defined]


def test_every_member_reads_as_the_eager_parse_made_it():
    raw = _zip(_feed())
    eager = extract_zip(raw)
    lazy = parse("gtfs_schedule_zip", raw)
    assert list(lazy) == list(eager)
    for name, frame in eager.items():
        got = lazy[name]
        assert got.schema == frame.schema
        assert got.equals(frame)
    assert dict(lazy).keys() == eager.keys()


def test_membership_and_listing_parse_nothing_large(parse_counter):
    raw = _zip(_feed())
    value = parse("gtfs_schedule_zip", raw)
    # Small members are parsed as the input is opened; the large one is not.
    assert "stop_times.txt" not in parse_counter
    assert "stop_times.txt" in value
    assert "stops.txt" not in value
    assert "notes/readme.md" not in value
    assert list(value.keys()) == [
        "agency.txt",
        "routes.txt",
        "trips.txt",
        "stop_times.txt",
    ]
    assert list(iter(value)) == list(value.keys())
    assert len(value) == 4
    assert value.get("stops.txt") is None
    assert "stop_times.txt" not in parse_counter
    assert value.parsed_names() == frozenset({"agency.txt", "routes.txt", "trips.txt"})


def test_a_member_is_parsed_once_on_first_read(parse_counter):
    value = parse("gtfs_schedule_zip", _zip(_feed()))
    first = value["stop_times.txt"]
    again = value.get("stop_times.txt")
    assert first is again
    assert parse_counter["stop_times.txt"] == 1
    assert "stop_times.txt" in value.parsed_names()


def test_items_and_values_parse_every_member(parse_counter):
    value = parse("gtfs_schedule_zip", _zip(_feed()))
    items = dict(value.items())
    assert list(items) == ["agency.txt", "routes.txt", "trips.txt", "stop_times.txt"]
    assert all(isinstance(v, pl.DataFrame) for v in value.values())
    assert parse_counter["stop_times.txt"] == 1


def test_a_context_built_from_inputs_parses_nothing(parse_counter):
    value = parse("gtfs_schedule_zip", _zip(_feed()))
    before = dict(parse_counter)
    ctx = PipelineContext(inputs={"schedule": value})
    assert parse_counter == before
    # The input is handed over as is: it is already read-only.
    assert ctx.inputs["schedule"] is value
    with pytest.raises(TypeError):
        ctx.inputs["schedule"]["stops.txt"] = pl.DataFrame()
    assert isinstance(ctx.inputs, MappingProxyType)


def test_a_dict_input_is_still_copied_and_wrapped():
    frames = {"stops.txt": pl.DataFrame({"stop_id": ["S1"]})}
    ctx = PipelineContext(inputs={"schedule": frames})
    frames["routes.txt"] = pl.DataFrame({"route_id": ["R"]})
    assert isinstance(ctx.inputs["schedule"], MappingProxyType)
    assert "routes.txt" not in ctx.inputs["schedule"]


def test_steps_and_checks_parse_only_what_they_read(parse_counter):
    seen: dict[str, object] = {}

    @step()
    def seed(ctx):
        ctx.output["agency.txt"] = ctx.inputs["schedule"]["agency.txt"]

    @check()
    def reads_trips(ctx):
        seen["trips"] = ctx.inputs["schedule"]["trips.txt"].height
        seen["has_stop_times"] = "stop_times.txt" in ctx.inputs["schedule"]

    raw = _zip(_feed())
    baseline = parse("gtfs_schedule_zip", raw)
    ctx = PipelineContext(
        inputs={"schedule": parse("gtfs_schedule_zip", raw), "baseline": baseline}
    )
    result = PipelineExecutor(fail_fast=False).execute([seed, reads_trips], ctx)
    assert result.success
    assert seen == {"trips": 2, "has_stop_times": True}
    # Neither the steps nor the checks phase touched the large members.
    assert "stop_times.txt" not in parse_counter


def test_a_check_gets_its_own_clone_of_an_input_member():
    """§Read-only by construction: a check's in-place change to an input
    frame reaches neither the run nor another check."""
    heights: dict[str, int] = {}

    @step()
    def seed(ctx):
        ctx.output["routes.txt"] = ctx.inputs["schedule"]["routes.txt"]

    @check()
    def a_mutates(ctx):
        frame = ctx.inputs["schedule"]["stop_times.txt"]
        frame.drop_in_place("stop_id")
        heights["a_cols"] = frame.width

    @check()
    def b_reads(ctx):
        heights["b_cols"] = ctx.inputs["schedule"]["stop_times.txt"].width

    value = parse("gtfs_schedule_zip", _zip(_feed()))
    ctx = PipelineContext(inputs={"schedule": value})
    executor = PipelineExecutor(fail_fast=False)
    result = executor.execute([seed, a_mutates, b_reads], ctx)
    assert result.success
    assert heights["a_cols"] == 3
    assert heights["b_cols"] == 4
    assert value["stop_times.txt"].width == 4


def test_a_check_sees_the_same_data_as_the_eager_view():
    captured: dict[str, pl.DataFrame] = {}

    @step()
    def seed(ctx):
        ctx.output = dict(ctx.inputs["schedule"])

    @check()
    def capture(ctx):
        for name, frame in ctx.inputs["schedule"].items():
            captured[name] = frame

    raw = _zip(_feed())
    ctx = PipelineContext(inputs={"schedule": parse("gtfs_schedule_zip", raw)})
    PipelineExecutor(fail_fast=False).execute([seed, capture], ctx)
    eager = extract_zip(raw)
    assert captured.keys() == eager.keys()
    for name, frame in eager.items():
        assert captured[name].equals(frame)


def test_concurrent_first_reads_parse_a_member_once(parse_counter):
    value = parse("gtfs_schedule_zip", _zip(_feed()))
    barrier = threading.Barrier(8)
    frames = []

    def read():
        barrier.wait()
        frames.append(value["stop_times.txt"])

    threads = [threading.Thread(target=read) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert parse_counter["stop_times.txt"] == 1
    assert all(f is frames[0] for f in frames)


def test_not_a_zip_still_fails_at_parse():
    with pytest.raises(zipfile.BadZipFile):
        parse("gtfs_schedule_zip", b"this is not a zip")


# --- Unparseable members -------------------------------------------------


def test_small_unparseable_members_are_absent_as_before(caplog):
    files = _feed()
    files["shapes.txt"] = "a,b\n1,2,3\n"  # ragged: more fields than the header
    files["blank.txt"] = "\n"
    raw = _zip(files)
    with caplog.at_level(logging.WARNING):
        value = parse("gtfs_schedule_zip", raw)
    eager = extract_zip(raw)
    assert list(value) == list(eager)
    assert "shapes.txt" not in value
    assert "feed_info.txt" not in value
    assert "blank.txt" not in value
    assert any(
        "Skipping unparseable shapes.txt" in r.getMessage() for r in caplog.records
    )


def _big_ragged() -> str:
    return _stop_times_csv() + "t9,S9,9,06:00:00,extra\n"


def test_a_large_unparseable_member_reads_as_absent_on_first_read(caplog):
    files = _feed()
    files["shapes.txt"] = _big_ragged()
    raw = _zip(files)
    value = parse("gtfs_schedule_zip", raw)
    assert "shapes.txt" not in extract_zip(raw)
    # Listed until something reads it: knowing it fails means parsing it.
    assert "shapes.txt" in value
    with caplog.at_level(logging.WARNING):
        with pytest.raises(UnparseableMemberError) as err:
            value["shapes.txt"]
    assert isinstance(err.value, KeyError)
    assert "shapes.txt" in str(err.value)
    assert "could not be parsed" in str(err.value)
    assert any(
        "Skipping unparseable shapes.txt" in r.getMessage() for r in caplog.records
    )
    # From then on it is absent, as the eager parse left it.
    assert "shapes.txt" not in value
    assert value.get("shapes.txt") is None
    assert list(value) == list(extract_zip(raw))


def test_items_values_and_init_skip_a_large_unparseable_member():
    from continuous_gtfs.builtins.schedule import InitScheduleOutput

    files = _feed()
    files["shapes.txt"] = _big_ragged()
    raw = _zip(files)
    value = parse("gtfs_schedule_zip", raw)
    assert [k for k, _ in value.items()] == list(extract_zip(raw))

    ctx = PipelineContext(inputs={"schedule": parse("gtfs_schedule_zip", raw)})
    InitScheduleOutput("schedule").apply(ctx)
    assert list(ctx.output) == list(extract_zip(raw))


def test_get_of_a_large_unparseable_member_returns_the_default():
    files = _feed()
    files["shapes.txt"] = _big_ragged()
    value = parse("gtfs_schedule_zip", _zip(files))
    assert value.get("shapes.txt") is None
    assert value.get("shapes.txt", "x") == "x"


# --- Copying ---------------------------------------------------------------


def test_pickle_and_deepcopy_give_an_equal_mapping():
    value = parse("gtfs_schedule_zip", _zip(_feed()))
    value["stop_times.txt"]
    for other in (
        pickle.loads(pickle.dumps(value)),
        copy.deepcopy(value),
        copy.copy(value),
    ):
        assert isinstance(other, ScheduleZip)
        assert list(other) == list(value)
        assert other["stop_times.txt"].equals(value["stop_times.txt"])


def test_repr_parses_nothing(parse_counter):
    value = parse("gtfs_schedule_zip", _zip(_feed()))
    text = repr(value)
    assert "stop_times.txt" in text
    assert "stop_times.txt" not in parse_counter


def test_extract_zip_is_still_an_eager_dict():
    raw = _zip(_feed())
    eager = extract_zip(raw)
    assert type(eager) is dict
    assert all(isinstance(v, pl.DataFrame) for v in eager.values())


def test_scheduled_zip_member_order_follows_the_archive():
    files = {
        "z.txt": "a\n1\n",
        "a.txt": "a\n1\n",
        "m.txt": _stop_times_csv(),
    }
    raw = _zip(files)
    assert (
        list(parse("gtfs_schedule_zip", raw))
        == list(extract_zip(raw))
        == ["z.txt", "a.txt", "m.txt"]
    )

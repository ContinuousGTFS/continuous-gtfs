"""package_zip streams each member into the archive, byte for byte as before.

specs/asset-registry.md §Output Assets: an output zip's bytes are its
identity, so the streamed packer must write exactly the bytes the 0.3.0
packer wrote (``tests/_reference_packer.py``, a verbatim copy) for the same
tables: same member order, headers, timestamps, method, level, and the same
DEFLATE stream.

Why the DEFLATE stream is the same when it is fed in pieces: a
``zlib.compressobj`` fed with ``compress()`` calls makes its block and match
decisions from the input bytes alone, as long as no call flushes before the
end (``Z_NO_FLUSH``, which ``compress()`` uses). Only ``flush()`` with
``Z_FINISH`` at the end of the member is called. The tests below pin that
for this zlib build across chunk sizes from 1 byte up, and pin the whole
archive against the reference packer for several tables, one of them large
enough that polars writes its CSV in dozens of pieces.
"""

from __future__ import annotations

import gc
import io
import random
import tracemalloc
import zlib
from datetime import date
from functools import cache

import polars as pl
import pytest

from continuous_gtfs import canonical_zip
from continuous_gtfs.canonical_zip import pack_entries
from continuous_gtfs.pipelines.schedule import extract_zip, package_zip

from . import _reference_packer as reference

# --- zlib: the stream does not depend on how the input is chunked ----------


def _deflate_whole(data: bytes) -> bytes:
    c = zlib.compressobj(6, zlib.DEFLATED, -15)
    return c.compress(data) + c.flush()


def _deflate_chunked(data: bytes, sizes) -> bytes:
    c = zlib.compressobj(6, zlib.DEFLATED, -15)
    out = []
    pos = 0
    for size in sizes:
        if pos >= len(data):
            break
        out.append(c.compress(data[pos : pos + size]))
        pos += size
    out.append(c.compress(data[pos:]))
    out.append(c.flush())
    return b"".join(out)


@cache
def _sample_inputs() -> dict[str, bytes]:
    rng = random.Random(2024)
    csv = "".join(
        f"t{i // 40},S{rng.randrange(5000)},{i % 40},{6 + i % 17:02d}:{i % 60:02d}:00\n"
        for i in range(60_000)
    ).encode()
    return {
        "empty": b"",
        "one byte": b"x",
        "csv": csv,
        "random": rng.randbytes(300_000),
        "repetitive": b"abc" * 200_000,
        # Longer than the 32 KiB window, so matches cross window slides.
        "long runs": (b"a" * 70_000 + b"b" * 70_000) * 3,
    }


@pytest.mark.parametrize("name", list(_sample_inputs()))
@pytest.mark.parametrize("size", [1, 2, 3, 7, 258, 4096, 32768, 65536, 604_395])
def test_deflate_stream_is_the_same_however_the_input_is_chunked(name, size):
    data = _sample_inputs()[name]
    if size <= 7:
        data = data[:40_000]  # one compress() call per byte or two: keep it quick
    whole = _deflate_whole(data)
    assert _deflate_chunked(data, iter(lambda: size, None)) == whole


def test_deflate_stream_is_the_same_for_random_chunk_sizes():
    rng = random.Random(7)
    for data in _sample_inputs().values():
        sizes = (rng.choice([1, 5, 100, 3000, 70_000]) for _ in iter(int, 1))
        assert _deflate_chunked(data, sizes) == _deflate_whole(data)


# --- The archive: identical to the 0.3.0 packer -----------------------------


def _frames_small() -> dict[str, pl.DataFrame]:
    return {
        "routes.txt": pl.DataFrame(
            {"route_id": ["R1", "R2"], "route_type": ["3", "3"]}
        ),
        "agency.txt": pl.DataFrame(
            {"agency_name": ["A"], "agency_url": ["u"], "agency_timezone": ["UTC"]}
        ),
    }


def _frames_awkward() -> dict[str, pl.DataFrame]:
    """Values that need quoting, non-ASCII text, nulls, non-string dtypes, an
    empty table, a table with no columns, and a nested path."""
    return {
        "stops.txt": pl.DataFrame(
            {
                "stop_id": ["S1", "S,2", 'S"3', "S\n4", None],
                "stop_name": ["Café", "Ünïcødé ✓", "", "  lead", "tab\there"],
                "stop_lat": [47.6, -0.000001, 1e10, None, 3.0],
                "wheelchair_boarding": [0, 1, 2, None, 1],
                "start": [date(2026, 1, 1)] * 5,
            }
        ),
        "empty.txt": pl.DataFrame({"a": pl.Series([], dtype=pl.Utf8)}),
        "nothing.txt": pl.DataFrame(),
        "extra/notes.txt": pl.DataFrame({"note": ["x"]}),
        "transfers.txt": pl.DataFrame(
            {"from_stop_id": ["S1"], "to_stop_id": ["S2"], "transfer_type": ["0"]}
        ),
    }


@cache
def _frames_large(rows: int = 400_000) -> dict[str, pl.DataFrame]:
    """About 21 MB of stop_times CSV: polars writes it in dozens of pieces."""
    i = pl.int_range(rows, eager=True).alias("i")

    def two(expr: pl.Expr) -> pl.Expr:
        return expr.cast(pl.Utf8).str.zfill(2)

    stop_times = pl.DataFrame(i).select(
        trip_id=pl.lit("A-") + (pl.col("i") // 37).cast(pl.Utf8).str.zfill(7),
        arrival_time=pl.concat_str(
            two(5 + pl.col("i") % 20),
            two(pl.col("i") % 60),
            two(pl.col("i") * 7 % 60),
            separator=":",
        ),
        departure_time=pl.concat_str(
            two(5 + pl.col("i") % 20),
            two(pl.col("i") % 60),
            two(pl.col("i") * 11 % 60),
            separator=":",
        ),
        stop_id=pl.lit("A-") + (pl.col("i") * 2654435761 % 9000).cast(pl.Utf8),
        stop_sequence=(pl.col("i") % 37).cast(pl.Utf8),
        shape_dist_traveled=pl.when(pl.col("i") % 5 == 0)
        .then((pl.col("i") * 37).cast(pl.Utf8))
        .otherwise(pl.lit("")),
    )
    trips = stop_times.select(
        pl.col("trip_id").unique(maintain_order=True),
    ).with_columns(route_id=pl.lit("R") + (pl.int_range(pl.len()) % 150).cast(pl.Utf8))
    return {"stop_times.txt": stop_times, "trips.txt": trips}


def _demo_feed_frames() -> dict[str, pl.DataFrame]:
    from .test_schedule_pipeline import _demo_fixture_zip_bytes

    return extract_zip(_demo_fixture_zip_bytes())


FIXTURES = {
    "small": _frames_small,
    "awkward": _frames_awkward,
    "demo feed": _demo_feed_frames,
    "large": _frames_large,
}


@pytest.mark.parametrize("compress", [True, False])
@pytest.mark.parametrize("fixture", list(FIXTURES))
def test_package_zip_bytes_match_the_unstreamed_packer(fixture, compress):
    frames = FIXTURES[fixture]()
    assert package_zip(frames, compress=compress) == reference.package_zip(
        frames, compress=compress
    )


def test_the_large_fixture_crosses_many_csv_batches():
    """Guard that the large fixture exercises streaming: polars hands the
    packer its stop_times CSV in many pieces, not one."""
    writes: list[int] = []

    class Counting:
        def write(self, data):
            writes.append(len(data))
            return len(data)

        def flush(self):
            pass

    _frames_large()["stop_times.txt"].write_csv(Counting())
    assert len(writes) >= 10
    assert max(writes) < sum(writes) / 10


@pytest.mark.parametrize("compress", [True, False])
def test_pack_entries_bytes_and_callables_match_the_unstreamed_packer(compress):
    rng = random.Random(3)
    entries = [
        ("b.txt", rng.randbytes(200_000)),
        ("a/c.txt", b""),
        ("a.txt", lambda: b"hello\n" * 50_000),
    ]
    assert pack_entries(entries, compress=compress) == reference.pack_entries(
        entries, compress=compress
    )
    assert pack_entries([], compress=compress) == reference.pack_entries(
        [], compress=compress
    )


def test_a_sink_flush_does_not_flush_the_deflate_stream():
    """polars may call flush() on the file it writes to. A zlib flush there
    (Z_SYNC_FLUSH) would add bytes and change the stream: the packer's sink
    must ignore it."""

    def write_with_flushes(sink):
        for i in range(50):
            sink.write(b"row,%d\n" % i * 2000)
            sink.flush()

    expected = io.BytesIO()
    write_with_flushes(expected)
    streamed = pack_entries(
        [("x.txt", canonical_zip.StreamedContent(write_with_flushes))], compress=True
    )
    assert streamed == reference.pack_entries(
        [("x.txt", expected.getvalue())], compress=True
    )


def test_streamed_content_is_written_only_when_its_entry_is():
    order: list[str] = []

    def writer(name):
        def write(sink):
            order.append(name)
            sink.write(name.encode())

        return canonical_zip.StreamedContent(write)

    pack_entries([("b.txt", writer("b")), ("a.txt", writer("a"))])
    assert order == ["a", "b"]


def test_package_zip_never_holds_a_whole_csv():
    """The unstreamed packer held a table's whole CSV and its deflated copy
    beside the archive. Streamed, Python holds the archive's compressed
    bytes and one piece at a time."""
    frames = _frames_large()
    csv_size = sum(len(df.write_csv().encode()) for df in frames.values())

    def peak(pack) -> int:
        gc.collect()
        tracemalloc.start()
        try:
            out = pack(frames)
            return tracemalloc.get_traced_memory()[1] - len(out)
        finally:
            tracemalloc.stop()

    before = peak(reference.package_zip)
    after = peak(package_zip)
    assert before > csv_size * 0.9
    assert after < csv_size * 0.25

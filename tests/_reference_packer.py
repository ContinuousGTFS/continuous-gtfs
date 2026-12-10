"""The 0.3.0 packer, verbatim: the reference the streamed packer must match.

Copied from ``continuous_gtfs/canonical_zip.py`` and ``_csv_bytes`` /
``package_zip`` in ``continuous_gtfs/pipelines/schedule.py`` at v0.3.0
(commit 6ff91ee), before members were streamed. Kept only so the tests can
compare bytes; never imported by the package.
"""

# ruff: noqa
from __future__ import annotations

import io
import struct
import zlib
from collections.abc import Callable, Iterable
from pathlib import Path

_LFH_SIG = 0x04034B50
_CDH_SIG = 0x02014B50
_EOCD_SIG = 0x06054B50
_FLAGS = 0x0800  # UTF-8 names, always — never varied per entry
_VERSION = 20
_DOS_TIME = 0x0000  # 00:00:00
_DOS_DATE = 0x0021  # 1980-01-01
_MAX_ENTRIES = 0xFFFF
_MAX_U32 = 0xFFFFFFFF
_STORE = 0
_DEFLATE = 8
_DEFLATE_LEVEL = 6  # pinned, never inherited from zlib's default


class CanonicalZipError(ValueError):
    """A tree the canonical encoding cannot represent, or a caller bug."""


def _validate_path(path: str) -> None:
    if not path or path.startswith("/") or "\\" in path:
        raise CanonicalZipError(f"invalid entry path: {path!r}")
    for segment in path.split("/"):
        if segment in ("", ".", ".."):
            raise CanonicalZipError(f"invalid entry path: {path!r}")


def _deflate(content: bytes) -> bytes:
    compressor = zlib.compressobj(_DEFLATE_LEVEL, zlib.DEFLATED, -15)
    return compressor.compress(content) + compressor.flush()


Content = bytes | Callable[[], bytes]


def pack_entries(
    entries: Iterable[tuple[str, Content]], *, compress: bool = False
) -> bytes:
    """Pack ``(path, content)`` pairs into the canonical archive.

    Input order is irrelevant — entries are sorted here, by the UTF-8
    bytes of their path. Duplicate or invalid paths are refused before
    any content is read. ``content`` may be a zero-argument callable
    returning the bytes: it is called only when its entry is written, so
    a caller encoding large members holds one member's bytes at a time.
    ``compress=True`` selects the DEFLATE variant (module docstring);
    the default is the STORE encoding tree paths are pinned to.
    """
    method = _DEFLATE if compress else _STORE
    items = [(path, content) for path, content in entries]
    if len(items) > _MAX_ENTRIES:
        raise CanonicalZipError(
            f"tree has {len(items)} file entries; the canonical archive "
            f"supports at most {_MAX_ENTRIES} (no ZIP64)"
        )
    for path, _ in items:
        _validate_path(path)
    items.sort(key=lambda kv: kv[0].encode("utf-8"))
    for (a, _), (b, _) in zip(items, items[1:], strict=False):
        if a == b:
            raise CanonicalZipError(f"duplicate entry path: {a!r}")

    out = io.BytesIO()
    central = bytearray()
    for i, (path, source) in enumerate(items):
        items[i] = (
            path,
            b"",
        )  # drop the reference so each member is freed once written
        content = source() if callable(source) else source
        del source
        name = path.encode("utf-8")
        if len(content) > _MAX_U32:
            raise CanonicalZipError(f"entry {path!r} is {len(content)} bytes; no ZIP64")
        crc = zlib.crc32(content) & 0xFFFFFFFF
        data = _deflate(content) if compress else content
        if len(data) > _MAX_U32:
            raise CanonicalZipError(f"entry {path!r} compresses past 4 GiB; no ZIP64")
        offset = out.tell()
        if offset > _MAX_U32:
            raise CanonicalZipError(
                f"archive exceeds 4 GiB at entry {path!r}; no ZIP64"
            )
        local_header = struct.pack(
            "<IHHHHHIIIHH",
            _LFH_SIG,
            _VERSION,
            _FLAGS,
            method,
            _DOS_TIME,
            _DOS_DATE,
            crc,
            len(data),
            len(content),
            len(name),
            0,  # extra length
        )
        out.write(local_header)
        out.write(name)
        out.write(data)
        central += struct.pack(
            "<IHHHHHHIIIHHHHHII",
            _CDH_SIG,
            _VERSION,  # version made by
            _VERSION,  # version needed
            _FLAGS,
            method,
            _DOS_TIME,
            _DOS_DATE,
            crc,
            len(data),
            len(content),
            len(name),
            0,  # extra length
            0,  # comment length
            0,  # disk number start
            0,  # internal attributes
            0,  # external attributes
            offset,
        )
        central += name
        # Release this member before the next one is encoded.
        del content, data

    cd_offset = out.tell()
    out.write(central)
    out.write(
        struct.pack(
            "<IHHHHIIH",
            _EOCD_SIG,
            0,
            0,
            len(items),
            len(items),
            len(central),
            cd_offset,
            0,
        )
    )
    # getvalue() hands back the buffer without a further copy.
    return out.getvalue()


import polars as pl  # noqa: E402
from functools import partial  # noqa: E402


def package_zip(datasets, *, compress=True):
    return pack_entries(
        ((filename, partial(_csv_bytes, df)) for filename, df in datasets.items()),
        compress=compress,
    )


def _csv_bytes(df):
    buf = io.BytesIO()
    df.write_csv(buf)
    return buf.getvalue()

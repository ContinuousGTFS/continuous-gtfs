"""A ``gtfs_schedule_zip`` input whose members are parsed on first read.

specs/transform-framework.md §PipelineContext: a ``gtfs_schedule_zip``
input is a read-only mapping of file name to ``polars.DataFrame``. It keeps
the zip's bytes and parses a member the first time something reads it, so a
pipeline that reads four files of a large feed never builds frames for the
rest. Every frame is the one an eager parse (``extract_zip``) makes: the same
reader, the same all-string columns, the same member order.

What reads parse, and what does not:

- ``name in m``, ``len(m)``, ``iter(m)``, ``m.keys()`` and ``repr(m)`` read
  the archive's directory only and parse nothing.
- ``m[name]`` and ``m.get(name)`` parse that member once; later reads return
  the same frame.
- ``m.items()``, ``m.values()``, ``dict(m)`` and ``m == other`` read every
  member, so they parse every member not parsed yet.

Members of :data:`EAGER_MEMBER_BYTES` or less (uncompressed) are parsed when
the mapping is made: it costs nothing worth saving, and it keeps the common
unparseable member, an empty or blank file, out of the listing exactly as an
eager parse did.

**Unparseable members.** An eager parse skipped a member that does not parse
as CSV, with a warning, so it was never listed. A small one still is never
listed. A larger one is listed until its first read, because knowing that it
fails means parsing it. That first read logs the same warning and raises
:class:`UnparseableMemberError`, a ``KeyError``, so ``m.get(name)`` returns
the default and ``except KeyError`` code keeps working; from then on the
member is absent. ``items()`` and ``values()`` skip it, as the eager dict
never held it.
"""

from __future__ import annotations

import io
import logging
import threading
import zipfile
from collections.abc import ItemsView, Iterator, Mapping, ValuesView
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)

#: Members whose uncompressed size is at most this many bytes are parsed when
#: the mapping is made, not on first read.
EAGER_MEMBER_BYTES = 64 * 1024


class UnparseableMemberError(KeyError):
    """A member of a schedule zip that does not parse as CSV.

    A ``KeyError``: the member reads as absent, as an eager parse left it.
    """

    def __init__(self, name: str, cause: BaseException) -> None:
        super().__init__(name)
        self.name = name
        self.cause = cause

    def __str__(self) -> str:
        return (
            f"{self.name!r} could not be parsed as CSV "
            f"({type(self.cause).__name__}: {self.cause}); "
            "an unparseable member of a gtfs_schedule_zip reads as absent"
        )


class MemberParseFailed(Exception):
    """Raised by :func:`_read_member` when an opened member is not CSV.
    The cause is the reader's own exception."""


def _read_member(zf: zipfile.ZipFile, name: str) -> pl.DataFrame:
    """The one reader for a schedule member: all-string columns.

    An error opening the member (an unsupported compression method, an
    encrypted entry) propagates as is, and fails the whole parse as it
    always did. An error reading it as CSV is raised as
    :class:`MemberParseFailed`: the member is skipped.
    """
    with zf.open(name) as f:
        try:
            return pl.read_csv(f, infer_schema_length=0)
        except Exception as e:
            raise MemberParseFailed(str(e)) from e


def _table_names(zf: zipfile.ZipFile) -> list[str]:
    """The ``.txt`` members in archive order, each name once."""
    return list(dict.fromkeys(n for n in zf.namelist() if n.endswith(".txt")))


class _LazyFrames(Mapping[str, pl.DataFrame]):
    """The views shared by a schedule zip and a check's copy of one:
    ``items()`` and ``values()`` skip a member that turns out unparseable,
    as the eager dict never held it."""

    __slots__ = ()

    def items(self) -> ItemsView[str, pl.DataFrame]:
        return _SkippingItems(self)

    def values(self) -> ValuesView[pl.DataFrame]:
        return _SkippingValues(self)


class _SkippingItems(ItemsView):
    def __iter__(self) -> Iterator[tuple[str, pl.DataFrame]]:
        for key in list(self._mapping):
            try:
                yield key, self._mapping[key]
            except UnparseableMemberError:
                continue


class _SkippingValues(ValuesView):
    def __iter__(self) -> Iterator[pl.DataFrame]:
        for _, value in _SkippingItems(self._mapping):
            yield value


class ScheduleZip(_LazyFrames):
    """A schedule zip's tables, file name → DataFrame, parsed on first read.

    Read-only: assigning or deleting an entry raises ``TypeError``. Safe to
    read from several threads; a member is parsed once.

    Args:
        raw: The zip's bytes. Kept, not copied, for as long as the mapping
            lives. A bad archive raises ``zipfile.BadZipFile`` here.
    """

    __slots__ = ("_raw", "_names", "_frames", "_unparseable", "_lock")

    def __init__(self, raw: bytes) -> None:
        self._raw = raw
        self._frames: dict[str, pl.DataFrame] = {}
        self._unparseable: dict[str, BaseException] = {}
        self._lock = threading.Lock()
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            self._names = _table_names(zf)
            for name in self._names:
                if zf.getinfo(name).file_size <= EAGER_MEMBER_BYTES:
                    self._parse(zf, name)
                else:
                    # Opening reads the member's local header only. A member
                    # that cannot be opened fails the parse now, as it did
                    # when every member was parsed here.
                    zf.open(name).close()

    def _parse(self, zf: zipfile.ZipFile, name: str) -> None:
        try:
            self._frames[name] = _read_member(zf, name)
        except MemberParseFailed as e:  # as extract_zip: skipped, logged
            cause = e.__cause__ or e
            logger.warning("Skipping unparseable %s: %s", name, cause)
            self._unparseable[name] = cause

    def __getitem__(self, name: str) -> pl.DataFrame:
        frame = self._frames.get(name)
        if frame is not None:
            return frame
        if name in self._unparseable:
            raise UnparseableMemberError(name, self._unparseable[name])
        if name not in self._names:
            raise KeyError(name)
        with self._lock:
            if name not in self._frames and name not in self._unparseable:
                with zipfile.ZipFile(io.BytesIO(self._raw)) as zf:
                    self._parse(zf, name)
        if name in self._unparseable:
            raise UnparseableMemberError(name, self._unparseable[name])
        return self._frames[name]

    def __contains__(self, name: object) -> bool:
        return name in self._names and name not in self._unparseable

    def __iter__(self) -> Iterator[str]:
        return (n for n in self._names if n not in self._unparseable)

    def __len__(self) -> int:
        return sum(1 for n in self._names if n not in self._unparseable)

    def parsed_names(self) -> frozenset[str]:
        """The members parsed so far. For tests and diagnostics."""
        return frozenset(self._frames)

    def check_view(self) -> Mapping[str, pl.DataFrame]:
        """A check's own copy (specs/transform-framework.md §Read-only by
        construction): reads go through this mapping, each returning a
        ``clone()`` of the member's frame, so an in-place change in a check
        reaches neither the run nor another check. Nothing is parsed until
        the check reads it."""
        return _CloneOnRead(self)

    def __reduce__(self) -> tuple[Any, ...]:
        # Pickling and copying make a fresh mapping over the same bytes.
        return (type(self), (self._raw,))

    def __copy__(self) -> ScheduleZip:
        return type(self)(self._raw)

    def __deepcopy__(self, memo: dict[int, Any]) -> ScheduleZip:
        return type(self)(self._raw)

    def __repr__(self) -> str:
        return f"ScheduleZip({list(self)!r}, parsed={sorted(self._frames)!r})"


class _CloneOnRead(_LazyFrames):
    """A read-only view of a :class:`ScheduleZip` that hands out clones."""

    __slots__ = ("_source",)

    def __init__(self, source: ScheduleZip) -> None:
        self._source = source

    def __getitem__(self, name: str) -> pl.DataFrame:
        return self._source[name].clone()

    def __contains__(self, name: object) -> bool:
        return name in self._source

    def __iter__(self) -> Iterator[str]:
        return iter(self._source)

    def __len__(self) -> int:
        return len(self._source)

    def __repr__(self) -> str:
        return f"<check view of {self._source!r}>"

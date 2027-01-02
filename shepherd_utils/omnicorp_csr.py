"""Omnicorp shared counts as a flat CSR file.

The shared-counts LMDB stores one B-tree entry per co-occurring pair of
omnicorp indices, keyed by the ASCII text ``"<i1>_<i2>"`` with the count as
ASCII decimal. That is ~27+ bytes a pair, a store several times larger than
the worker's memory, and one random page fault per pair looked up.

This format holds the same pairs in 8 bytes each, grouped by their lower
index, so the pairs of one index are one contiguous run of the file:

* a 4096-byte header: ``MAGIC``, then ``num_rows`` and ``num_pairs`` (uint64);
* ``offsets``: ``num_rows + 1`` uint64. The pairs whose lower index is ``i``
  are ``records[offsets[i]:offsets[i + 1]]``;
* ``records`` (page aligned): ``num_pairs`` uint64, each
  ``(higher_index << 32) | count``, ascending within a row. Packing the count
  into the record means one page read answers a lookup, and a row is still a
  sorted uint64 array to binary search.

Everything is little-endian. Indices and counts must fit in 32 bits.

A lookup of many pairs (``SharedCountsCSR.lookup``) groups them by lower
index, asks the kernel to read the needed rows ahead in one go, and binary
searches each row with numpy: its cost follows the number of distinct
indices, not the number of pairs.
"""

import mmap
import os
import threading
from typing import Callable, Iterable, Optional, Tuple

import numpy as np

MAGIC = b"OMNICSR1"
HEADER_SIZE = 4096
_PAGE = 4096
_U64 = np.dtype("<u8")
_MAX_U32 = 0xFFFFFFFF
_COUNT_MASK = np.uint64(_MAX_U32)
_SHIFT = np.uint64(32)

#: Rows up to this size are always read ahead whole before they are searched.
PREFETCH_ALWAYS_BYTES = 256 * 1024
#: A larger row is read ahead whole only when it is searched for at least one
#: pair per this many bytes of it; otherwise a binary search touches less.
PREFETCH_BYTES_PER_LOOKUP = 64 * 1024

#: How much of a file is read at a time to warm it.
WARM_CHUNK_BYTES = 8 * 1024 * 1024

#: ``(index_a, index_b, counts)`` arrays of equal length: a chunk of pairs.
Chunk = Tuple[np.ndarray, np.ndarray, np.ndarray]


def _records_offset(num_rows: int) -> int:
    end = HEADER_SIZE + (num_rows + 1) * 8
    return -(-end // _PAGE) * _PAGE


def _normalise(chunk: Chunk) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """A chunk as ``(low, high, count)`` int64 arrays, range checked."""
    a, b, counts = (np.asarray(x, dtype=np.int64) for x in chunk)
    if not (len(a) == len(b) == len(counts)):
        raise ValueError("a chunk's index and count arrays differ in length")
    low, high = np.minimum(a, b), np.maximum(a, b)
    if len(low) and (low.min() < 0 or high.max() > _MAX_U32):
        raise ValueError("omnicorp index outside the uint32 range")
    if len(counts) and (counts.min() < 0 or counts.max() > _MAX_U32):
        raise ValueError("shared count outside the uint32 range")
    return low, high, counts


def build_shared_counts_csr(
    path: str,
    chunks: Callable[[], Iterable[Chunk]],
    sort_batch: int = 8_000_000,
    progress: Optional[Callable[[str], None]] = None,
) -> Tuple[int, int]:
    """Write the pairs ``chunks()`` yields to a CSR file at ``path``.

    ``chunks`` is called twice (once to size the rows, once to fill them) and
    must yield the same pairs both times, in any order. A pair is unordered:
    ``(a, b)`` and ``(b, a)`` are the same pair, and a pair that appears twice
    raises ``ValueError``. Memory use is bounded by the chunk size,
    ``sort_batch`` records, and 16 bytes per row -- or the largest single row,
    if that is bigger.

    The file is written beside ``path`` and renamed into place when complete.
    Returns ``(num_rows, num_pairs)``.
    """
    say = progress or (lambda _msg: None)

    # Pass 1: how many pairs each row holds.
    row_counts = np.zeros(0, dtype=np.int64)
    for chunk in chunks():
        low, _high, _counts = _normalise(chunk)
        if not len(low):
            continue
        seen = np.bincount(low)
        if len(seen) > len(row_counts):
            seen[: len(row_counts)] += row_counts
            row_counts = seen
        else:
            row_counts[: len(seen)] += seen
    num_rows = len(row_counts)
    offsets = np.zeros(num_rows + 1, dtype=np.int64)
    np.cumsum(row_counts, out=offsets[1:])
    num_pairs = int(offsets[-1])
    say(f"counted {num_pairs:,} pairs in {num_rows:,} rows")

    records_at = _records_offset(num_rows)
    tmp_path = f"{path}.tmp-{os.getpid()}"
    try:
        with open(tmp_path, "wb") as f:
            header = MAGIC + np.array([num_rows, num_pairs], dtype=_U64).tobytes()
            f.write(header.ljust(HEADER_SIZE, b"\0"))
            f.write(offsets.astype(_U64).tobytes())
            f.truncate(records_at + num_pairs * 8)

        if num_pairs:
            records = np.memmap(
                tmp_path, dtype=_U64, mode="r+", offset=records_at, shape=(num_pairs,)
            )
            _fill_rows(records, offsets, chunks, num_pairs)
            say("rows filled; sorting")
            _sort_rows(records, offsets, sort_batch)
            records.flush()
            del records

        # Opened for writing: Windows refuses to fsync a read-only handle.
        with open(tmp_path, "r+b") as f:
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        raise
    return num_rows, num_pairs


def _fill_rows(records, offsets, chunks, num_pairs: int) -> None:
    """Pass 2: place every pair in its row (rows are sorted afterwards)."""
    fill = offsets[:-1].copy()
    written = 0
    for chunk in chunks():
        low, high, counts = _normalise(chunk)
        if not len(low):
            continue
        if low.max() >= len(fill):
            raise ValueError("the source changed between the two passes")
        order = np.argsort(low, kind="stable")
        low = low[order]
        packed = (high[order].astype(np.uint64) << _SHIFT) | counts[order].astype(
            np.uint64
        )
        rows, first, sizes = np.unique(low, return_index=True, return_counts=True)
        if ((fill[rows] + sizes) > offsets[rows + 1]).any():
            raise ValueError("the source changed between the two passes")
        positions = np.repeat(fill[rows] - first, sizes) + np.arange(len(low))
        records[positions] = packed
        fill[rows] += sizes
        written += len(low)
    if written != num_pairs:
        raise ValueError("the source changed between the two passes")


def _sort_rows(records, offsets, sort_batch: int) -> None:
    """Pass 3: sort each row by its higher index, and reject repeated pairs."""
    num_rows = len(offsets) - 1
    row = 0
    while row < num_rows:
        # As many whole rows as fit the batch (always at least one).
        limit = offsets[row] + sort_batch
        end_row = int(np.searchsorted(offsets, limit, side="right")) - 1
        end_row = min(max(end_row, row + 1), num_rows)
        start, end = int(offsets[row]), int(offsets[end_row])
        if end > start:
            segment = np.array(records[start:end])
            sizes = np.diff(offsets[row : end_row + 1])
            row_ids = np.repeat(np.arange(row, end_row), sizes)
            order = np.lexsort((segment, row_ids))
            segment = segment[order]
            same = (segment[1:] >> _SHIFT) == (segment[:-1] >> _SHIFT)
            same &= row_ids[1:] == row_ids[:-1]
            if same.any():
                at = int(np.flatnonzero(same)[0])
                raise ValueError(
                    f"pair {int(row_ids[at])}_{int(segment[at] >> _SHIFT)} "
                    "appears more than once"
                )
            records[start:end] = segment
        row = end_row


def warm_file(path: str, chunk_bytes: int = WARM_CHUNK_BYTES) -> int:
    """Read a whole file once, front to back, to fill the page cache.

    Sequential, so it runs at the disk's throughput rather than one page
    per lookup. Only worth it when the file fits in the memory the worker
    can use for page cache. Returns the bytes read.
    """
    total = 0
    with open(path, "rb", buffering=0) as f:
        if hasattr(os, "posix_fadvise"):
            os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_SEQUENTIAL)
        while True:
            data = f.read(chunk_bytes)
            if not data:
                return total
            total += len(data)


def warm_file_in_background(path: str, on_done=None) -> threading.Thread:
    """``warm_file`` on a daemon thread; ``on_done(bytes, error)`` when over."""

    def _run():
        try:
            read = warm_file(path)
        except Exception as error:  # the warm-up is only an optimisation
            if on_done:
                on_done(0, error)
        else:
            if on_done:
                on_done(read, None)

    thread = threading.Thread(target=_run, name="omnicorp-warm", daemon=True)
    thread.start()
    return thread


class SharedCountsCSR:
    """Read-only view of a shared-counts CSR file.

    The file is memory mapped, so every process that opens it shares one copy
    in the page cache and opening costs nothing.
    """

    def __init__(self, path: str):
        self.path = path
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            header = f.read(24)
        if len(header) < 24 or header[:8] != MAGIC:
            raise ValueError(f"{path} is not an omnicorp shared-counts CSR file")
        self.num_rows, self.num_pairs = (
            int(x) for x in np.frombuffer(header, dtype=_U64, offset=8, count=2)
        )
        self._records_at = _records_offset(self.num_rows)
        if size != self._records_at + self.num_pairs * 8:
            raise ValueError(
                f"{path} is {size} bytes, not the "
                f"{self._records_at + self.num_pairs * 8} its header describes "
                "(truncated or partly copied?)"
            )
        self._offsets = np.memmap(
            path, dtype=_U64, mode="r", offset=HEADER_SIZE, shape=(self.num_rows + 1,)
        )
        if int(self._offsets[0]) != 0 or int(self._offsets[-1]) != self.num_pairs:
            raise ValueError(f"{path} has a corrupt row index")
        # One map of the whole file for the records, so the read-ahead hints
        # can be given in file offsets. An empty store has nothing to map.
        self._file = open(path, "rb")
        self._mmap = mmap.mmap(self._file.fileno(), 0, access=mmap.ACCESS_READ)
        self._records = np.frombuffer(
            self._mmap, dtype=_U64, offset=self._records_at, count=self.num_pairs
        )

    def close(self) -> None:
        self._records = self._offsets = None
        try:
            self._mmap.close()
        except BufferError:
            # A caller still holds a view of the map; it goes with that view.
            pass
        self._file.close()

    def _prefetch(self, starts: np.ndarray, ends: np.ndarray, lookups: np.ndarray):
        """Ask the kernel to start reading the rows about to be searched.

        Page faults are served one at a time, and for a file read at random
        the kernel gives up reading around them; this hands it every needed
        row up front instead, so a cold lookup's reads go out together. Huge
        rows searched for only a few pairs are left to the binary search.
        """
        if not hasattr(self._mmap, "madvise"):
            return
        nbytes = (ends - starts) * 8
        wanted = (nbytes <= PREFETCH_ALWAYS_BYTES) | (
            nbytes <= lookups * PREFETCH_BYTES_PER_LOOKUP
        )
        page = mmap.PAGESIZE
        begin = (self._records_at + starts[wanted] * 8) // page * page
        stop = self._records_at + ends[wanted] * 8
        if not len(begin):
            return
        # Merge runs of adjacent rows into single hints.
        joined = np.flatnonzero(begin[1:] > stop[:-1])
        range_begin = begin[np.concatenate(([0], joined + 1))].tolist()
        range_stop = stop[np.concatenate((joined, [len(stop) - 1]))].tolist()
        madvise = self._mmap.madvise
        for b, s in zip(range_begin, range_stop):
            try:
                madvise(mmap.MADV_WILLNEED, b, s - b)
            except OSError:
                return

    def lookup(self, index_a, index_b) -> np.ndarray:
        """Shared counts of each ``(index_a[i], index_b[i])`` pair, in order.

        Returns an int64 array, 0 where the store has no entry for the pair
        (indices it has never seen included).
        """
        a = np.asarray(index_a, dtype=np.int64)
        b = np.asarray(index_b, dtype=np.int64)
        low, high = np.minimum(a, b), np.maximum(a, b)
        out = np.zeros(len(low), dtype=np.int64)
        known = np.flatnonzero((low >= 0) & (low < self.num_rows) & (high <= _MAX_U32))
        if not len(known):
            return out

        # Group by row, ascending within the row: the rows are then visited in
        # file order and each row's search moves forward through it.
        key = (low[known].astype(np.uint64) << _SHIFT) | high[known].astype(np.uint64)
        order = np.argsort(key)
        known = known[order]
        key = key[order]
        rows = (key >> _SHIFT).astype(np.int64)
        # What a record is compared against: the neighbour with a zero count.
        needles = (key & _COUNT_MASK) << _SHIFT

        group_start = np.flatnonzero(np.concatenate(([True], rows[1:] != rows[:-1])))
        group_end = np.append(group_start[1:], len(rows))
        group_rows = rows[group_start]
        row_start = self._offsets[group_rows].astype(np.int64)
        row_end = self._offsets[group_rows + 1].astype(np.int64)
        self._prefetch(row_start, row_end, group_end - group_start)

        records = self._records
        position = np.empty(len(rows), dtype=np.int64)
        for g0, g1, s, e in zip(
            group_start.tolist(),
            group_end.tolist(),
            row_start.tolist(),
            row_end.tolist(),
        ):
            position[g0:g1] = records[s:e].searchsorted(needles[g0:g1]) + s

        # A needle past the end of its row found nothing.
        inside = np.flatnonzero(position < np.repeat(row_end, group_end - group_start))
        found = records[position[inside]]
        hit = (found >> _SHIFT) == (needles[inside] >> _SHIFT)
        out[known[inside[hit]]] = (found[hit] & _COUNT_MASK).astype(np.int64)
        return out

    def warm(self, chunk_bytes: int = WARM_CHUNK_BYTES) -> int:
        """``warm_file`` for this store's file."""
        return warm_file(self.path, chunk_bytes)

    def warm_in_background(self, on_done=None) -> threading.Thread:
        """``warm_file_in_background`` for this store's file."""
        return warm_file_in_background(self.path, on_done)

"""The flat CSR shared-counts file (shepherd_utils/omnicorp_csr.py) and the
converter that builds it from the LMDB
(scripts/convert_omnicorp_shared_counts.py)."""

import sys
from pathlib import Path

import lmdb
import numpy as np
import pytest

from shepherd_utils import omnicorp_csr
from shepherd_utils.omnicorp_csr import SharedCountsCSR, build_shared_counts_csr

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

import convert_omnicorp_shared_counts as converter  # noqa: E402


def _build(path, pairs, chunk=3, **kwargs):
    """Write ``{(a, b): count}`` to a CSR file, a few pairs per chunk."""
    items = list(pairs.items())

    def chunks():
        for i in range(0, len(items), chunk):
            part = items[i : i + chunk]
            yield (
                np.array([a for (a, _b), _c in part]),
                np.array([b for (_a, b), _c in part]),
                np.array([c for _pair, c in part]),
            )

    return build_shared_counts_csr(str(path), chunks, **kwargs)


def _random_pairs(rng, n, nodes):
    pairs = {}
    for a, b in rng.integers(0, nodes, (n, 2)).tolist():
        if a != b:
            # Hubs: a third of the pairs share index 7.
            a = 7 if rng.random() < 0.33 and b != 7 else a
            pairs[(min(a, b), max(a, b))] = int(rng.integers(0, 5_000))
    return pairs


def test_lookup_returns_counts_in_order_and_zero_for_misses(tmp_path):
    path = tmp_path / "sc.csr"
    assert _build(path, {(1, 2): 10, (2, 3): 5, (0, 4000000000): 4294967295}) == (3, 3)

    store = SharedCountsCSR(str(path))
    counts = store.lookup(
        [2, 1, 3, 4000000000, 1, 9, -1, 2], [1, 3, 2, 0, 2, 99, 2, 2**40]
    )
    assert counts.dtype == np.int64
    # Either order of a pair; (1, 3) is absent; 9 and -1 and 2**40 are unknown.
    assert counts.tolist() == [10, 0, 5, 4294967295, 10, 0, 0, 0]
    assert store.lookup([], []).tolist() == []
    store.close()


def test_lookup_matches_a_dict_on_random_data(tmp_path):
    rng = np.random.default_rng(1)
    pairs = _random_pairs(rng, 5_000, 300)
    path = tmp_path / "sc.csr"
    # A tiny sort batch, so rows are sorted across several batches and the
    # hub row is larger than one.
    num_rows, num_pairs = _build(path, pairs, chunk=97, sort_batch=50)
    assert num_pairs == len(pairs)

    store = SharedCountsCSR(str(path))
    assert (store.num_rows, store.num_pairs) == (num_rows, num_pairs)
    a = rng.integers(0, 320, 20_000)
    b = rng.integers(0, 320, 20_000)
    expected = [
        pairs.get((min(x, y), max(x, y)), 0) for x, y in zip(a.tolist(), b.tolist())
    ]
    assert store.lookup(a, b).tolist() == expected
    store.close()


def test_lookup_without_readahead_hints(tmp_path, monkeypatch):
    """The hints are an optimisation: a platform that refuses them still reads."""
    path = tmp_path / "sc.csr"
    _build(path, {(1, 2): 10, (5, 6): 3})
    store = SharedCountsCSR(str(path))

    class _NoMadvise:
        def madvise(self, *args):
            raise OSError("not supported")

    monkeypatch.setattr(store, "_mmap", _NoMadvise())
    assert store.lookup([1, 5], [2, 6]).tolist() == [10, 3]


def test_prefetch_skips_huge_rows_searched_for_few_pairs(tmp_path, monkeypatch):
    path = tmp_path / "sc.csr"
    _build(path, {(0, b): 1 for b in range(1, 200)} | {(300, 301): 2})
    store = SharedCountsCSR(str(path))
    monkeypatch.setattr(omnicorp_csr, "PREFETCH_ALWAYS_BYTES", 64)
    monkeypatch.setattr(omnicorp_csr, "PREFETCH_BYTES_PER_LOOKUP", 8)
    hinted = []

    class _Recorder:
        def madvise(self, _advice, start, length):
            hinted.append((start, length))

    real = store._mmap
    monkeypatch.setattr(store, "_mmap", _Recorder())
    assert store.lookup([0, 300], [5, 301]).tolist() == [1, 2]
    # Only the one-record row of index 300 (the file's last record) is hinted.
    file_size = path.stat().st_size
    assert len(hinted) == 1
    start, length = hinted[0]
    assert start % 4096 == 0 and start + length == file_size
    monkeypatch.setattr(store, "_mmap", real)
    store.close()


def test_empty_store(tmp_path):
    path = tmp_path / "sc.csr"
    assert _build(path, {}) == (0, 0)
    store = SharedCountsCSR(str(path))
    assert store.lookup([1, 2], [2, 3]).tolist() == [0, 0]
    assert store.warm() == path.stat().st_size
    store.close()


def test_warm_reads_the_whole_file(tmp_path):
    path = tmp_path / "sc.csr"
    _build(path, _random_pairs(np.random.default_rng(2), 2_000, 100))
    store = SharedCountsCSR(str(path))
    assert store.warm(chunk_bytes=1000) == path.stat().st_size

    done = []
    store.warm_in_background(lambda read, error: done.append((read, error))).join()
    assert done == [(path.stat().st_size, None)]
    store.close()


def test_warm_in_background_reports_failure(tmp_path):
    path = tmp_path / "sc.csr"
    _build(path, {(1, 2): 3})
    store = SharedCountsCSR(str(path))
    store.path = str(tmp_path / "gone.csr")
    done = []
    store.warm_in_background(lambda read, error: done.append((read, error))).join()
    assert done[0][0] == 0 and isinstance(done[0][1], OSError)
    store.close()


@pytest.mark.parametrize(
    "pairs, message",
    [
        ({(1, 2): 3, (2, 1): 4}, "1_2 appears more than once"),
        ({(1, 2**32): 3}, "index outside the uint32 range"),
        ({(-1, 2): 3}, "index outside the uint32 range"),
        ({(1, 2): 2**32}, "count outside the uint32 range"),
        ({(1, 2): -1}, "count outside the uint32 range"),
    ],
)
def test_build_rejects_bad_pairs_and_leaves_no_file(tmp_path, pairs, message):
    path = tmp_path / "sc.csr"
    with pytest.raises(ValueError, match=message):
        _build(path, pairs)
    assert list(tmp_path.iterdir()) == []


def test_build_rejects_a_source_that_changes_between_passes(tmp_path):
    passes = iter(
        [
            [(np.array([1]), np.array([2]), np.array([3]))],
            [(np.array([1, 1]), np.array([2, 3]), np.array([3, 4]))],
        ]
    )
    with pytest.raises(ValueError, match="changed between the two passes"):
        build_shared_counts_csr(str(tmp_path / "sc.csr"), lambda: next(passes))
    assert list(tmp_path.iterdir()) == []


def test_build_replaces_an_existing_file_only_when_complete(tmp_path):
    path = tmp_path / "sc.csr"
    _build(path, {(1, 2): 3})
    with pytest.raises(ValueError):
        _build(path, {(1, 2): 3, (2, 1): 4})
    store = SharedCountsCSR(str(path))
    assert store.lookup([1], [2]).tolist() == [3]
    store.close()


def test_open_rejects_foreign_truncated_and_corrupt_files(tmp_path):
    path = tmp_path / "sc.csr"
    _build(path, {(1, 2): 3, (2, 5): 4})
    data = path.read_bytes()

    foreign = tmp_path / "foreign"
    foreign.write_bytes(b"not a csr file" * 400)
    with pytest.raises(ValueError, match="not an omnicorp shared-counts CSR"):
        SharedCountsCSR(str(foreign))

    truncated = tmp_path / "truncated"
    truncated.write_bytes(data[:-8])
    with pytest.raises(ValueError, match="truncated or partly copied"):
        SharedCountsCSR(str(truncated))

    corrupt = tmp_path / "corrupt"
    start = omnicorp_csr.HEADER_SIZE
    corrupt.write_bytes(data[:start] + b"\x01" + data[start + 1 :])
    with pytest.raises(ValueError, match="corrupt row index"):
        SharedCountsCSR(str(corrupt))


# --- the converter


def _write_lmdb(path, entries):
    env = lmdb.open(str(path), subdir=False, map_size=10 * 1024 * 1024)
    with env.begin(write=True) as txn:
        for key, value in entries.items():
            txn.put(key, value)
    env.close()


def test_parse_decimals_parses_and_is_strict():
    parsed = converter.parse_chunk(
        [b"1_2", b"30_4000000000", b"0_7"], [b"5", b"0", b"4294967295"]
    )
    assert [x.tolist() for x in parsed] == [
        [1, 30, 0],
        [2, 4000000000, 7],
        [5, 0, 4294967295],
    ]
    assert converter.parse_decimals([], 2).shape == (0, 2)


@pytest.mark.parametrize(
    "keys",
    [
        [b"1_2_3", b"4"],  # the right number of separators overall, misplaced
        [b"12", b"3_4"],
        [b"_2"],
        [b"1_"],
        [b"1_2\n3"],
        [b"a_1"],
        [b"1_ 2"],
        [b"-1_2"],
        [b"1_2", b""],
        [b"1_12345678901"],
    ],
)
def test_parse_chunk_rejects_malformed_keys(keys):
    with pytest.raises(ValueError):
        converter.parse_chunk(keys, [b"1"] * len(keys))


@pytest.mark.parametrize("value", [b"", b"1.0", b"+1", b"1 ", b"1e5", b"\x00\x01"])
def test_parse_chunk_rejects_non_decimal_values(value):
    with pytest.raises(ValueError, match="not ASCII decimal"):
        converter.parse_chunk([b"1_2", b"3_4"], [b"7", value])


def _convert(monkeypatch, *argv):
    monkeypatch.setattr(sys, "argv", ["convert_omnicorp_shared_counts.py", *argv])
    converter.main()


def test_converter_round_trips_an_lmdb(tmp_path, monkeypatch, capsys):
    rng = np.random.default_rng(3)
    pairs = _random_pairs(rng, 3_000, 2_000)
    # LMDB key order is byte order ("10_5" < "9_1"), not numeric order.
    _write_lmdb(
        tmp_path / "sc.lmdb",
        {f"{a}_{b}".encode(): str(c).encode() for (a, b), c in pairs.items()},
    )
    out = tmp_path / "sc.csr"

    _convert(monkeypatch, str(tmp_path / "sc.lmdb"), str(out), "--chunk-size", "256")

    assert f"verified: all {len(pairs):,} pairs" in capsys.readouterr().out
    store = SharedCountsCSR(str(out))
    assert store.num_pairs == len(pairs)
    a = np.array([p[0] for p in pairs])
    b = np.array([p[1] for p in pairs])
    assert store.lookup(b, a).tolist() == list(pairs.values())
    store.close()

    # An existing output is kept unless --force is given.
    with pytest.raises(SystemExit):
        _convert(monkeypatch, str(tmp_path / "sc.lmdb"), str(out))
    _convert(monkeypatch, str(tmp_path / "sc.lmdb"), str(out), "--force", "--no-verify")
    assert "verified" not in capsys.readouterr().out


def test_converter_fails_on_an_unexpected_lmdb(tmp_path, monkeypatch):
    _write_lmdb(tmp_path / "sc.lmdb", {b"1_2": b"3", b"2_3": b"\x00\x00\x00\x05"})
    out = tmp_path / "sc.csr"
    with pytest.raises(ValueError, match="not ASCII decimal"):
        _convert(monkeypatch, str(tmp_path / "sc.lmdb"), str(out))
    assert not out.exists()


def test_converter_verification_catches_a_wrong_file(tmp_path, monkeypatch):
    _write_lmdb(tmp_path / "sc.lmdb", {b"1_2": b"3", b"2_3": b"5"})
    out = tmp_path / "sc.csr"

    class _Wrong(SharedCountsCSR):
        def lookup(self, a, b):
            return super().lookup(a, b) + 1

    monkeypatch.setattr(converter, "SharedCountsCSR", _Wrong)
    with pytest.raises(SystemExit, match="FAILED: 1_2 is 3 in the LMDB but 4"):
        _convert(monkeypatch, str(tmp_path / "sc.lmdb"), str(out))


def test_build_fsyncs_through_a_writable_handle(tmp_path, monkeypatch):
    """Windows fails os.fsync on a read-only handle with EBADF, which lost a
    finished conversion at its last step."""
    import fcntl
    import os

    modes = []
    real_fsync = os.fsync

    def _fsync(fd):
        modes.append(fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE)
        real_fsync(fd)

    monkeypatch.setattr(omnicorp_csr.os, "fsync", _fsync)
    _build(tmp_path / "sc.csr", {(1, 2): 3})
    assert modes == [os.O_RDWR]

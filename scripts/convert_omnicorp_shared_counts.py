#!/usr/bin/env python
"""Convert the omnicorp shared-counts LMDB to the flat CSR file the
aragorn.omnicorp worker reads in preference (see shepherd_utils/omnicorp_csr.py).

  python scripts/convert_omnicorp_shared_counts.py \\
      omnicorp_lmdb/shared_counts.lmdb omnicorp_lmdb/shared_counts.csr

The LMDB is only read. It is scanned twice to build the file and, unless
--no-verify is given, a third time to check that every pair in it reads back
from the new file with the same count. The output is written next to its
final path and renamed into place at the end, so an interrupted run leaves
nothing a worker would pick up. Needs about 8 bytes of disk per pair (roughly
a third of the LMDB's size), and the `lmdb` and `numpy` packages.
"""

import argparse
import os
import sys
import time
from itertools import islice

import lmdb
import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from shepherd_utils.omnicorp_csr import (  # noqa: E402
    SharedCountsCSR,
    build_shared_counts_csr,
)

_POWERS = 10 ** np.arange(11, dtype=np.int64)


def parse_decimals(tokens, per_line, separator=b"_"):
    """Parse ASCII decimal text in bulk: ``tokens`` is a sequence of bytes,
    each ``per_line`` unsigned integers joined by ``separator``. Returns an
    int64 array of shape ``(len(tokens), per_line)``.

    Strict, like the worker's LMDB reader: anything that isn't plain decimal
    digits in exactly that layout raises ``ValueError`` instead of being
    guessed at. (Done with numpy over the joined bytes because ``int()`` per
    entry is what would dominate a conversion of hundreds of millions.)
    """
    if not tokens:
        return np.empty((0, per_line), dtype=np.int64)
    text = np.frombuffer(b"\n".join(tokens) + b"\n", dtype=np.uint8)
    newline = text == 10
    is_separator = newline | (text == separator[0])
    ends = np.flatnonzero(is_separator)
    digits = text.astype(np.int64) - 48
    if (
        len(ends) != len(tokens) * per_line
        # every per_line-th separator, and only those, ends a line
        or not np.array_equal(
            np.flatnonzero(newline[ends]),
            np.arange(per_line - 1, len(ends), per_line),
        )
        or ((digits < 0) | (digits > 9))[~is_separator].any()
    ):
        raise ValueError("not ASCII decimal in the expected layout")
    starts = np.concatenate(([0], ends[:-1] + 1))
    lengths = ends - starts
    if len(ends) and (lengths.min() < 1 or lengths.max() > 10):
        raise ValueError("an empty or over-long number")
    # Each digit's power of ten is its distance from the end of its number.
    number = np.cumsum(is_separator) - is_separator
    exponent = ends[number] - np.arange(len(text)) - 1
    digits[is_separator] = 0
    exponent[is_separator] = 0
    values = np.add.reduceat(digits * _POWERS[exponent], starts)
    return values.reshape(len(tokens), per_line)


def parse_chunk(keys, values):
    """``b"<i1>_<i2>"`` keys and ASCII decimal values as three int64 arrays."""
    try:
        indices = parse_decimals(keys, 2)
        counts = parse_decimals(values, 1)
    except ValueError as error:
        for key, value in zip(keys, values):
            halves = key.split(b"_")
            if len(halves) != 2 or not all(h.isdigit() for h in halves):
                raise ValueError(f"unexpected shared-counts key {key!r}") from error
            if not value.isdigit():
                raise ValueError(
                    f"shared-counts value for {key!r} is not ASCII decimal: "
                    f"{value[:32]!r}"
                ) from error
        raise
    return indices[:, 0], indices[:, 1], counts[:, 0]


def lmdb_chunks(env, chunk_size, label, total):
    """Every entry of the LMDB, in key order, as parsed chunks."""
    started = time.monotonic()
    done = 0
    last_report = started
    with env.begin(buffers=False) as txn:
        entries = iter(txn.cursor())
        while True:
            batch = list(islice(entries, chunk_size))
            if not batch:
                break
            keys, values = zip(*batch)
            yield parse_chunk(keys, values)
            done += len(batch)
            now = time.monotonic()
            if now - last_report >= 15:
                last_report = now
                rate = done / (now - started)
                print(
                    f"  {label}: {done:,}/{total:,} "
                    f"({100 * done / max(total, 1):.1f}%, {rate / 1e6:.2f}M/s)",
                    flush=True,
                )


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("lmdb_path", help="the shared_counts.lmdb file to read")
    parser.add_argument("csr_path", help="the shared_counts.csr file to write")
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=1_000_000,
        help="LMDB entries parsed at a time (default: %(default)s)",
    )
    parser.add_argument(
        "--no-verify",
        action="store_true",
        help="skip reading every pair back from the new file",
    )
    parser.add_argument(
        "--force", action="store_true", help="overwrite an existing output file"
    )
    args = parser.parse_args()

    if os.path.exists(args.csr_path) and not args.force:
        parser.error(f"{args.csr_path} exists; pass --force to overwrite it")

    env = lmdb.open(
        args.lmdb_path,
        subdir=os.path.isdir(args.lmdb_path),
        readonly=True,
        lock=False,
    )
    total = env.stat()["entries"]
    print(f"{args.lmdb_path}: {total:,} entries")

    passes = iter(("pass 1/2 (count)", "pass 2/2 (fill)"))
    started = time.monotonic()
    num_rows, num_pairs = build_shared_counts_csr(
        args.csr_path,
        lambda: lmdb_chunks(env, args.chunk_size, next(passes), total),
        progress=lambda message: print(f"  {message}", flush=True),
    )
    size = os.path.getsize(args.csr_path)
    print(
        f"wrote {args.csr_path}: {num_pairs:,} pairs, {num_rows:,} rows, "
        f"{size / 2**30:.2f} GiB in {time.monotonic() - started:.0f}s"
    )
    if num_pairs != total:
        sys.exit(f"FAILED: wrote {num_pairs:,} pairs but the LMDB has {total:,}")

    if not args.no_verify:
        store = SharedCountsCSR(args.csr_path)
        checked = 0
        for a, b, counts in lmdb_chunks(env, args.chunk_size, "verify", total):
            found = store.lookup(a, b)
            if not np.array_equal(found, counts):
                at = int(np.flatnonzero(found != counts)[0])
                sys.exit(
                    f"FAILED: {int(a[at])}_{int(b[at])} is {int(counts[at])} in "
                    f"the LMDB but {int(found[at])} in {args.csr_path}"
                )
            checked += len(counts)
        store.close()
        print(f"verified: all {checked:,} pairs read back identically")


if __name__ == "__main__":
    main()

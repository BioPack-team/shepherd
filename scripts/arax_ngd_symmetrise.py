#!/usr/bin/env python3
"""Make xCRG's NGD database symmetric: every score in both nodes' rows.

    python scripts/arax_ngd_symmetrise.py SOURCE.sqlite OUTPUT.sqlite
    python scripts/arax_ngd_symmetrise.py --check FILE.sqlite

``curie_ngd`` holds one row per node: a JSON list of ``[neighbour, score,
...]``. xCRG expects a pair's score to be in both nodes' rows. In
``curie_ngd_v1.0_tier0-20260928.sqlite`` it is not: the row of a node with a
single PMID is empty, though the rows of the nodes it shares that PMID with
name it (853,733 scores, 12% of the pairs that have one, in 497,330 empty
rows). See docs/ARAX_PERFORMANCE.md.

For each pair whose score is in only one node's row, the same entry is added
to the other node's row. Nothing else changes: the source is only read, rows
that need no entry are copied as they are, and the output is checked before
the script says it is symmetric. ``--check`` only counts the one-sided
scores of a file. Needs numpy; the tier0-20260928 file takes about two
minutes and grows from 1,499 to 1,539 MB.
"""

import argparse
import collections
import json
import math
import os
import shutil
import sqlite3
import sys
import time

import numpy as np

MASK = (1 << 32) - 1


def valid(score):
    """As the package reads a score: a finite number above zero."""
    try:
        value = float(score)
    except (TypeError, ValueError):
        return False
    return math.isfinite(value) and value > 0.0


def entries(text):
    """A row's entries, or [] when it can't be read (as the package)."""
    try:
        rows = json.loads(text)
        return [e for e in rows if isinstance(e, list) and len(e) >= 2]
    except Exception:
        return []


def directed(path, ids):
    """Sorted array of (row's node << 32 | neighbour) for every valid score."""
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    chunks, chunk = [], []
    for curie, text in con.execute("SELECT curie, ngd FROM curie_ngd"):
        a = ids.setdefault(curie, len(ids))
        for entry in entries(text):
            if valid(entry[1]):
                b = ids.setdefault(str(entry[0]), len(ids))
                if a != b:
                    chunk.append(a << 32 | b)
        if len(chunk) >= 2_000_000:
            chunks.append(np.array(chunk, dtype=np.uint64))
            chunk = []
    con.close()
    chunks.append(np.array(chunk, dtype=np.uint64))
    return np.unique(np.concatenate(chunks))


def one_sided(keys):
    """The (a, b) keys whose mirror (b, a) is absent."""
    mirror = (keys & np.uint64(MASK)) << np.uint64(32) | keys >> np.uint64(32)
    return keys[~np.isin(mirror, keys, assume_unique=True)]


def check(path):
    """(scores, scores in one row only) of a file."""
    keys = directed(path, {})
    return len(keys), len(one_sided(keys))


def symmetrise(source, output):
    """Write ``output``; return the number of scores left in one row only."""
    a = argparse.Namespace(source=source, output=output)
    started = time.time()

    ids = {}
    keys = directed(a.source, ids)
    missing = one_sided(keys)
    print(
        f"Source: {len(keys):,} scores, {len(missing):,} in one row only "
        f"({time.time() - started:.0f}s)"
    )
    wanted = set(missing.tolist())
    del keys, missing

    # The entries to add, per node whose row lacks them
    additions = collections.defaultdict(list)
    con = sqlite3.connect(f"file:{a.source}?mode=ro", uri=True)
    columns = [row[1] for row in con.execute("PRAGMA table_info(curie_ngd)")]
    for curie, text in con.execute("SELECT curie, ngd FROM curie_ngd"):
        a_id = ids[curie]
        last = {}  # the package keeps a neighbour's last valid entry
        for entry in entries(text):
            if valid(entry[1]):
                last[str(entry[0])] = entry
        for neighbour, entry in last.items():
            if a_id << 32 | ids[neighbour] in wanted:
                additions[neighbour].append([curie] + entry[1:])
    con.close()
    added = sum(len(v) for v in additions.values())
    print(
        f"Adding {added:,} entries to {len(additions):,} rows ({time.time() - started:.0f}s)"
    )

    shutil.copyfile(a.source, a.output)
    out = sqlite3.connect(a.output)
    new_rows = 0
    for curie, extra in additions.items():
        row = out.execute(
            "SELECT ngd FROM curie_ngd WHERE curie = ?", (curie,)
        ).fetchone()
        if row is None:
            if columns[:2] != ["curie", "ngd"]:
                sys.exit(f"{curie} has no row, and the table's columns are {columns}")
            out.execute(
                "INSERT INTO curie_ngd (curie, ngd) VALUES (?, ?)",
                (curie, json.dumps(extra)),
            )
            new_rows += 1
            continue
        text = row[0].rstrip()
        try:
            readable = isinstance(json.loads(text), list)
        except Exception:
            readable = False
        if not readable:
            new = json.dumps(extra)
        elif text[:-1].rstrip().endswith("["):  # an empty list
            new = json.dumps(extra)
        else:
            # The row's own text, with the entries appended
            new = text[:-1] + ", " + json.dumps(extra)[1:]
        out.execute("UPDATE curie_ngd SET ngd = ? WHERE curie = ?", (new, curie))
    out.commit()
    out.execute("VACUUM")
    out.close()

    scores, left = check(a.output)
    before, after = os.path.getsize(a.source), os.path.getsize(a.output)
    print(f"Output: {scores:,} scores, {left:,} in one row only, {new_rows:,} new rows")
    print(
        f"Size: {before / 2**20:,.0f} MB -> {after / 2**20:,.0f} MB "
        f"({time.time() - started:.0f}s)"
    )
    return left


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("source")
    ap.add_argument("output", nargs="?")
    ap.add_argument("--check", action="store_true", help="only count, write nothing")
    a = ap.parse_args()
    if a.check:
        scores, left = check(a.source)
        print(f"{scores:,} scores, {left:,} in one row only")
        sys.exit(1 if left else 0)
    if not a.output:
        ap.error("an output path is needed")
    if os.path.exists(a.output):
        sys.exit(f"{a.output} exists: remove it or choose another name")
    if symmetrise(a.source, a.output):
        sys.exit("NOT symmetric: do not use the output")
    print("Symmetric.")


if __name__ == "__main__":
    main()

"""scripts/arax_ngd_symmetrise.py: every NGD score in both nodes' rows."""

import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

import arax_ngd_symmetrise as symmetrise  # noqa: E402

ROWS = {
    # in both rows
    "NCBIGene:1": '[["CHEBI:1", 0.25, 3], ["CHEBI:2", 0.4, 1], ["CHEBI:3", 0.6, 1]]',
    "CHEBI:1": '[["NCBIGene:1", 0.25, 3]]',
    # a single-PMID node: an empty row, named by the gene's
    "CHEBI:2": "[]",
    # CHEBI:3 has no row at all
    # not a score: zero
    "CHEBI:4": '[["NCBIGene:1", 0.0, 1]]',
}


def _write(path, rows, pmid_length=False):
    con = sqlite3.connect(path)
    extra = ", pmid_length INTEGER" if pmid_length else ""
    con.execute(f"CREATE TABLE curie_ngd (curie TEXT PRIMARY KEY, ngd TEXT{extra})")
    marks = "?, ?, 1" if pmid_length else "?, ?"
    con.executemany(f"INSERT INTO curie_ngd VALUES ({marks})", rows.items())
    con.commit()
    con.close()


def _read(path):
    con = sqlite3.connect(path)
    rows = dict(con.execute("SELECT curie, ngd FROM curie_ngd"))
    con.close()
    return rows


def test_one_sided_scores_are_added_to_the_other_row(tmp_path):
    source, output = tmp_path / "in.sqlite", tmp_path / "out.sqlite"
    _write(source, ROWS)
    assert symmetrise.check(source) == (4, 2)

    assert symmetrise.symmetrise(source, output) == 0

    assert symmetrise.check(output) == (6, 0)
    rows = _read(output)
    assert json.loads(rows["CHEBI:2"]) == [["NCBIGene:1", 0.4, 1]]
    assert json.loads(rows["CHEBI:3"]) == [["NCBIGene:1", 0.6, 1]]
    # rows that needed nothing keep their own text, and the source is as it was
    for curie in ("NCBIGene:1", "CHEBI:1", "CHEBI:4"):
        assert rows[curie] == ROWS[curie]
    assert _read(source) == ROWS


def test_a_row_with_entries_keeps_them(tmp_path):
    source, output = tmp_path / "in.sqlite", tmp_path / "out.sqlite"
    rows = {
        "A:1": '[["B:1", 0.5, 2], ["C:1", 0.7, 4]]',
        "B:1": '[["A:1", 0.5, 2]]',
        "C:1": '[["B:1", 0.9, 1]]',
    }
    _write(source, rows, pmid_length=True)

    assert symmetrise.symmetrise(source, output) == 0

    after = _read(output)
    assert json.loads(after["C:1"]) == [["B:1", 0.9, 1], ["A:1", 0.7, 4]]
    assert json.loads(after["B:1"]) == [["A:1", 0.5, 2], ["C:1", 0.9, 1]]
    assert after["A:1"] == rows["A:1"]

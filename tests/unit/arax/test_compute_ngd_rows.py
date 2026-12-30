"""compute_ngd reads one curie_ngd row per query, not one per answer.

An overlay scores pairs that share the query's pinned node, and either of a
pair's two rows can answer it. ComputeNGD reads the shared one.
"""

import json

import pytest

from shepherd_utils.arax.Overlay.compute_ngd import ComputeNGD

PINNED = "MONDO:0005148"
ANSWERS = [f"CHEBI:{n}" for n in range(50)]


class Cursor:
    """The curie_ngd table, remembering which rows were asked for."""

    def __init__(self, rows):
        self.rows = rows
        self.asked = []
        self._row = None

    def execute(self, _sql, parameters):
        curie = parameters[0]
        self.asked.append(curie)
        self._row = self.rows.get(curie)

    def fetchone(self):
        return None if self._row is None else (json.dumps(self._row),)


def overlay(rows):
    """A ComputeNGD with nothing but what the lookup reads."""
    from collections import Counter

    out = ComputeNGD.__new__(ComputeNGD)
    out.curie_ngd_cursor = Cursor(rows)
    out.precomputed_ngd_cache = {}
    out.ngd_endpoint_counts = Counter()
    return out


def both_rows(pmids=True):
    """Each pair in both curies' rows, with the same value, as the published
    database holds all but its empty rows."""
    rows = {PINNED: []}
    for n, answer in enumerate(ANSWERS):
        entry = [round(0.1 + n / 100, 3)]
        if pmids:
            entry.append([100 + n, 200 + n])
        rows[PINNED].append([answer, *entry])
        rows[answer] = [[PINNED, *entry]]
    return rows


def test_the_shared_curies_row_answers_every_pair():
    ngd = overlay(both_rows())

    found = [ngd._lookup_precomputed_ngd(answer, PINNED) for answer in ANSWERS]

    assert [value for value, _pmids in found] == [
        round(0.1 + n / 100, 3) for n in range(len(ANSWERS))
    ]
    assert found[0][1] == frozenset({100, 200})
    # the first pair knows of no shared curie yet, so it reads the first
    # answer's row; the pinned node's row answers that pair and all the rest
    assert ngd.curie_ngd_cursor.asked == [ANSWERS[0], PINNED]
    assert set(ngd.precomputed_ngd_cache) == {ANSWERS[0], PINNED}


@pytest.mark.parametrize("pinned_first", [True, False])
def test_the_value_is_the_same_whichever_row_is_read(pinned_first):
    """The rows agree, so the answer does not depend on the order they are
    read in."""
    pairs = [
        (PINNED, answer) if pinned_first else (answer, PINNED) for answer in ANSWERS
    ]
    ngd = overlay(both_rows())

    found = [ngd._lookup_precomputed_ngd(*pair) for pair in pairs]

    assert found == [
        (round(0.1 + n / 100, 3), frozenset({100 + n, 200 + n}))
        for n in range(len(ANSWERS))
    ]
    assert len(ngd.curie_ngd_cursor.asked) <= 2


def test_a_pair_the_shared_row_lacks_is_read_from_the_others():
    """The published database leaves the row of a node with one PMID empty
    while the other node's row still names it."""
    rows = both_rows()
    missing = ANSWERS[7]
    rows[PINNED] = [entry for entry in rows[PINNED] if entry[0] != missing]
    ngd = overlay(rows)

    found = [ngd._lookup_precomputed_ngd(answer, PINNED) for answer in ANSWERS]

    assert [value for value, _pmids in found] == [
        round(0.1 + n / 100, 3) for n in range(len(ANSWERS))
    ]
    assert missing in ngd.curie_ngd_cursor.asked


def test_a_pair_in_neither_row_is_not_found():
    rows = {PINNED: [], ANSWERS[0]: []}
    ngd = overlay(rows)

    assert ngd._lookup_precomputed_ngd(ANSWERS[0], PINNED) == (None, None)
    assert ngd._lookup_precomputed_ngd(ANSWERS[1], PINNED) == (None, None)
    # a curie with no row at all is remembered as having none
    assert ngd.precomputed_ngd_cache[ANSWERS[1]] == {}


def test_a_row_without_shared_pmids_gives_an_empty_set():
    """The pathfinder's tier0-20260621 layout: [neighbor, ngd] with no
    PMIDs."""
    ngd = overlay(both_rows(pmids=False))

    assert ngd._lookup_precomputed_ngd(ANSWERS[0], PINNED) == (0.1, frozenset())


def test_without_the_database_nothing_is_looked_up():
    ngd = overlay({})
    ngd.curie_ngd_cursor = None

    assert ngd._lookup_precomputed_ngd(ANSWERS[0], PINNED) == (None, None)

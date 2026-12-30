"""xCRG's answer candidates, over a graph whose edges are scored already.

catrax-xcrg answers an inferred MVP2 query ("which chemicals increase this
gene's activity?") by asking Retriever for every chemical with a direct
``affects`` edge to the pinned gene, and for every chemical that reaches it
through one of 487 transcription factors. That second part is the expensive
one: six Retriever queries whose answers hold tens of thousands of chemicals,
all of which are parsed, merged and scored, before ``filter_results`` keeps
the best 500.

A candidate's score is a sum over the edges that support it (xcrg's
``ranking.Custom_Ranker``), and each edge's term depends only on that edge:
its publication, study and evidence counts, its knowledge level, agent type
and confidence score. None of it depends on the query. So
``scripts/build_arax_xcrg_graph.py`` scores every qualified ``affects`` edge
once per graph release and writes the search graph this module reads:

    offsets.npy         int64, each subject's first slot, and one past the last
    targets.npy         int32, the object in each slot
    scores.npy          float32, the score of the slot's edge
    aspect.npy          uint8, which aspect qualifiers the slot's edge carries
    direction.npy       uint8, and which direction qualifiers
    r_offsets.npy       the same by object: int64
    r_sources.npy       int32
    r_scores.npy        float32
    r_aspect.npy        uint8
    r_direction.npy     uint8
    sub_offsets.npy     int64, each node's first subclass child
    sub_children.npy    int32, the children themselves
    category_set.npy    int32, each node's categories, as an index into
                        meta.json's list of the distinct category lists
    ids.bin             the nodes' CURIEs, one after another
    id_offsets.npy      int64, where each CURIE starts, and the end
    id_order.npy        int32, the nodes in the order of their CURIEs
    meta.json           what it was built from, the qualifier values the two
                        bitmasks stand for, and the scoring it used

The files are memory-mapped, so the pool's processes share one copy.

``candidates`` then scores every chemical that the two-hop queries could
answer with, and returns the best ones. The worker pins those in the queries
it sends (``shepherd_utils/arax_xcrg_candidates.py``), which leaves xCRG to
parse, merge and rank a fraction of what it does now, and leaves Retriever a
query whose every end is pinned.

**The answer is meant to be the same one.** What makes that so is the margin:
``candidates`` keeps far more than the 500 results a query returns, and every
candidate it drops scores below every candidate it keeps, by xCRG's own
formula. A candidate's score also carries one term this module does not know,
the NGD of the pair (at most ``ngd_score_factor``), so the kept set is
extended by that much again: a dropped candidate cannot reach the top 500
however its NGD turns out. The direct query is not narrowed at all, so every
chemical with a direct edge is in the answer whatever this module says, and
the halving that xCRG applies to a candidate without direct edges is applied
here to every candidate, which can only understate the ones that have them.

What it does not cover: the pinned node's and the transcription factors'
subclass children are followed (Retriever expands a pinned node by one
subclass hop, and the edges of a child are bound as a composite edge, whose
score this module uses), but a deeper chain is not; and an attribute that a
future xCRG scores and this module does not would narrow the wrong set, which
is why ``meta.json`` records the package version the scores were built for and
``check_release`` warns when it has moved on.
"""

import json
import os

import numpy as np

VERSION = 1

# A query's two sign-compatible templates, as the direction qualifier of (e0,
# e1) -- the chemical's edge to the transcription factor, and the factor's
# edge to the gene (xcrg.models.DIRECTION_TEMPLATES)
TEMPLATES = {
    "increased": (("increased", "increased"), ("decreased", "decreased")),
    "decreased": (("increased", "decreased"), ("decreased", "increased")),
}

ARRAYS = (
    "offsets",
    "targets",
    "scores",
    "aspect",
    "direction",
    "r_offsets",
    "r_sources",
    "r_scores",
    "r_aspect",
    "r_direction",
    "sub_offsets",
    "sub_children",
    "category_set",
    "id_offsets",
    "id_order",
)
BLOBS = ("ids",)
FILES = (*(f"{a}.npy" for a in ARRAYS), *(f"{b}.bin" for b in BLOBS), "meta.json")

_graphs: dict = {}


def bits_of(values, wanted) -> int:
    """A bitmask over *values*, as the search graph's qualifier arrays hold
    them."""
    at = {value: 1 << n for n, value in enumerate(values)}
    return sum(at[value] for value in set(wanted) if value in at)


class SearchGraph:
    """The files of a search graph, memory-mapped."""

    def __init__(self, directory: str):
        with open(os.path.join(directory, "meta.json"), encoding="utf-8") as file:
            self.meta = json.load(file)
        if self.meta.get("version") != VERSION:
            raise ValueError(
                f"{directory} is search graph version {self.meta.get('version')}; "
                f"this code reads version {VERSION}. Build it again."
            )
        self.directory = directory
        for name in ARRAYS:
            setattr(
                self,
                name,
                np.load(os.path.join(directory, f"{name}.npy"), mmap_mode="r"),
            )
        for name in BLOBS:
            path = os.path.join(directory, f"{name}.bin")
            blob = (
                b""
                if not os.path.getsize(path)
                else np.memmap(path, dtype=np.uint8, mode="r")
            )
            setattr(self, name, blob)
        # The distinct category lists, as sets, in the order category_set
        # indexes them
        self.category_sets = [frozenset(c) for c in self.meta["categories"]]
        # The qualifier values the two bitmasks stand for, and which of them a
        # query's own value matches
        qualifiers = self.meta["qualifiers"]
        self.aspect_bits = {
            value: bits_of(qualifiers["aspects"], descendants)
            for value, descendants in qualifiers["aspect_descendants"].items()
        }
        self.direction_bits = {
            value: bits_of(qualifiers["directions"], descendants)
            for value, descendants in qualifiers["direction_descendants"].items()
        }
        scoring = self.meta["scoring"]
        # What a composite edge scores: the edge Retriever binds in place of
        # one whose end is a subclass child of a pinned node
        self.composite_score = float(scoring["composite_score"])
        # The most a pair's NGD can add to a candidate's score
        self.ngd_score_factor = float(scoring["ngd_score_factor"])
        self.package_version = scoring["catrax-xcrg"]
        # The release of the knowledge graph it was built from, None if that
        # graph did not say
        self.release = (self.meta.get("graph_metadata") or {}).get("version")

    def __len__(self) -> int:
        return len(self.offsets) - 1

    def _id_bytes(self, node: int) -> bytes:
        return bytes(self.ids[self.id_offsets[node] : self.id_offsets[node + 1]])

    def index(self, curie: str) -> int | None:
        """The node with a CURIE, or None."""
        wanted = curie.encode()
        low, high = 0, len(self)
        while low < high:
            middle = (low + high) // 2
            if self._id_bytes(int(self.id_order[middle])) < wanted:
                low = middle + 1
            else:
                high = middle
        if low == len(self):
            return None
        node = int(self.id_order[low])
        return node if self._id_bytes(node) == wanted else None

    def indexes(self, curies) -> np.ndarray:
        """The nodes with these CURIEs, leaving out the ones it does not
        hold."""
        found = (self.index(curie) for curie in curies)
        return np.array([n for n in found if n is not None], dtype=np.int64)

    def curie(self, node: int) -> str:
        return self._id_bytes(node).decode()

    def curies(self, nodes) -> list[str]:
        return [self.curie(int(node)) for node in nodes]

    def side(self, incoming: bool) -> tuple:
        """The CSR that holds each node's incoming (or outgoing) edges:
        ``(offsets, the node at the other end, scores, aspect, direction)``."""
        if incoming:
            return (
                self.r_offsets,
                self.r_sources,
                self.r_scores,
                self.r_aspect,
                self.r_direction,
            )
        return self.offsets, self.targets, self.scores, self.aspect, self.direction

    def category_mask(self, categories) -> np.ndarray:
        """Whether each category list holds any of *categories*, so that
        ``mask[graph.category_set[nodes]]`` is gandalf's own check on nodes."""
        wanted = set(categories)
        return np.fromiter(
            (not wanted.isdisjoint(c) for c in self.category_sets),
            dtype=np.bool_,
            count=len(self.category_sets),
        )

    def children(self, node: int) -> np.ndarray:
        """A node's subclass children, which Retriever's one subclass hop
        finds when the node is pinned."""
        start, end = self.sub_offsets[node], self.sub_offsets[node + 1]
        return np.asarray(self.sub_children[start:end], dtype=np.int64)

    def read_through(self) -> int:
        """Read every file once, so the page cache holds them before the first
        query. Returns the bytes read."""
        total = 0
        for name in FILES:
            with open(os.path.join(self.directory, name), "rb") as file:
                while block := file.read(1 << 24):
                    total += len(block)
        return total


def is_present(directory: str) -> bool:
    return bool(directory) and all(
        os.path.isfile(os.path.join(directory, name)) for name in FILES
    )


def open_graph(directory: str) -> "SearchGraph | None":
    """The search graph in a directory, opened once per process; None when
    the directory does not hold one."""
    if directory not in _graphs:
        if not is_present(directory):
            return None
        _graphs[directory] = SearchGraph(directory)
    return _graphs[directory]


def check_release(graph: SearchGraph, package_version: str | None) -> list[str]:
    """What is out of step between the search graph and what is installed, as
    one message each. The scores are the package's own, so another version of
    it may score an edge differently; the graph release is checked against
    Retriever's answer, by ``other_release``."""
    problems = []
    if package_version and package_version != graph.package_version:
        problems.append(
            f"the search graph in {graph.directory} was scored with "
            f"catrax-xcrg {graph.package_version}, and {package_version} is "
            "installed; build it again"
        )
    return problems


def other_release(graph: SearchGraph, response: dict) -> str | None:
    """The knowledge graph release of a Retriever response, when it is not the
    one the search graph was built from."""
    versions = response.get("data_release_versions") or {}
    release = versions.get("translator_kg")
    if release and graph.release and release != graph.release:
        return release
    return None


def _slots(offsets, nodes: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """``(owner, slot)`` for every CSR slot of *nodes*: each slot, and the
    position in *nodes* of the node it belongs to."""
    starts = np.asarray(offsets[nodes], dtype=np.int64)
    counts = np.asarray(offsets[nodes + 1], dtype=np.int64) - starts
    owner = np.repeat(np.arange(len(nodes), dtype=np.int64), counts)
    if not len(owner):
        return owner, owner
    slot = np.arange(len(owner), dtype=np.int64) + np.repeat(
        starts - (np.cumsum(counts) - counts), counts
    )
    return owner, slot


def _edges(
    graph: SearchGraph,
    nodes: np.ndarray,
    incoming: bool,
    aspect_bits: int,
    direction_bits: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """The edges of *nodes*, in one direction, whose qualifiers a query's own
    match: for each, the position in *nodes* of the node it was read from, the
    node at its other end, and its score."""
    offsets, others, scores, aspect, direction = graph.side(incoming)
    owner, slot = _slots(offsets, nodes)
    if not len(slot):
        empty = np.zeros(0, dtype=np.int64)
        return empty, empty, np.zeros(0, dtype=np.float64)
    keep = (np.asarray(aspect[slot]) & aspect_bits).astype(bool)
    keep &= (np.asarray(direction[slot]) & direction_bits).astype(bool)
    slot = slot[keep]
    return (
        owner[keep],
        np.asarray(others[slot], dtype=np.int64),
        np.asarray(scores[slot], dtype=np.float64),
    )


def _expand(graph: SearchGraph, node: int) -> tuple[np.ndarray, np.ndarray]:
    """A pinned node and its subclass children, and for each whether it is a
    child (so that its edges are bound as composite edges)."""
    children = graph.children(node)
    nodes = np.concatenate([np.array([node], dtype=np.int64), children])
    is_child = np.zeros(len(nodes), dtype=np.bool_)
    is_child[1:] = True
    return nodes, is_child


def _middles(graph: SearchGraph, factors: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """The nodes the middle of a path can be -- the transcription factors and
    their subclass children -- sorted, with the factor each belongs to. A node
    that is both a factor and another factor's child counts as the factor it
    is: its own edges are bound then, not composite ones."""
    nodes = [factors]
    owner = [factors]
    for factor in factors.tolist():
        children = graph.children(factor)
        if len(children):
            nodes.append(children)
            owner.append(np.full(len(children), factor, dtype=np.int64))
    nodes = np.concatenate(nodes)
    owner = np.concatenate(owner)
    # itself first, so that the first of each run of a node is the one kept
    order = np.lexsort((nodes != owner, nodes))
    nodes, owner = nodes[order], owner[order]
    first = np.concatenate([[True], nodes[1:] != nodes[:-1]])
    return nodes[first], owner[first]


class Candidates:
    """What ``candidates`` found.

    Attributes:
        curies: The CURIEs to pin, best first; empty when there is nothing to
            narrow.
        considered: How many candidates the search graph found.
        kept: How many of them are in ``curies``.
        cut: The score of the last candidate kept by rank, before the margin.
        narrowed: Whether pinning these is worth it (some were left out).
        reason: Why it is not, when it is not.
    """

    def __init__(self, curies, considered, kept, cut, narrowed, reason=""):
        self.curies = curies
        self.considered = considered
        self.kept = kept
        self.cut = cut
        self.narrowed = narrowed
        self.reason = reason

    def __repr__(self) -> str:
        return (
            f"Candidates(kept={self.kept} of {self.considered}, "
            f"narrowed={self.narrowed}, reason={self.reason!r})"
        )


def candidates(
    graph: SearchGraph,
    pinned: str,
    pinned_is_subject: bool,
    aspect: str,
    direction: str,
    answer_categories,
    factor_curies,
    factor_categories=("biolink:Gene",),
    limit: int = 2000,
) -> Candidates:
    """The chemicals (or genes) xCRG's two-hop queries could answer with,
    scored as xCRG scores them, best first.

    Args:
        pinned: The CURIE of the query's pinned endpoint.
        pinned_is_subject: Whether that endpoint is the query edge's subject
            (a pinned chemical, whose answers are genes) rather than its
            object (a pinned gene, whose answers are chemicals).
        aspect: The query's ``object_aspect_qualifier``.
        direction: The query's ``object_direction_qualifier``.
        answer_categories: The categories of the query's open endpoint.
        factor_curies: The transcription factors, as the package's context
            leaves them (without TP53 or either endpoint).
        factor_categories: The categories of the query's middle node.
        limit: How many candidates to keep by rank, before the NGD margin.
            Fewer than the 500 results a query returns is raised to 500.
    """
    nothing = ([], 0, 0, 0.0, False)
    start = graph.index(pinned)
    if start is None:
        return Candidates(*nothing, reason=f"{pinned} is not in the search graph")
    if direction not in TEMPLATES:
        return Candidates(*nothing, reason=f"unknown direction {direction!r}")
    if aspect not in graph.aspect_bits:
        return Candidates(*nothing, reason=f"unknown aspect {aspect!r}")
    aspect_bits = graph.aspect_bits[aspect]
    factors = np.unique(graph.indexes(factor_curies))
    factor_ok = graph.category_mask(factor_categories)
    if len(factors):
        factors = factors[factor_ok[np.asarray(graph.category_set[factors])]]
    if not len(factors):
        return Candidates(*nothing, reason="no transcription factor is in it")

    middles, middle_factor = _middles(graph, factors)
    answer_ok = graph.category_mask(answer_categories)
    pinned_nodes, pinned_is_child = _expand(graph, start)
    # The pinned node's edges lie towards the middle of the path: an incoming
    # edge when it is the query edge's object
    incoming = not pinned_is_subject

    reached_nodes: list[np.ndarray] = []
    reached_scores: list[np.ndarray] = []
    for first, second in TEMPLATES[direction]:
        near, far = (first, second) if pinned_is_subject else (second, first)

        # The hop between the pinned node and the middle of the path
        owner, nodes, scores = _edges(
            graph, pinned_nodes, incoming, aspect_bits, graph.direction_bits[near]
        )
        at = np.searchsorted(middles, nodes)
        at[at == len(middles)] = 0
        keep = middles[at] == nodes
        at, scores = at[keep], scores[keep]
        if not len(at):
            continue
        composite = (middles[at] != middle_factor[at]) | pinned_is_child[owner[keep]]
        scores = np.where(composite, graph.composite_score, scores)
        # Every path through a middle node carries all of that node's edges to
        # the pinned node, so their scores are summed once per middle here,
        # and added once per candidate that reaches it below
        near_score = np.bincount(at, scores, minlength=len(middles))
        through = np.unique(at)

        # The hop between the middle of the path and the candidates
        owner, nodes, scores = _edges(
            graph, middles[through], incoming, aspect_bits, graph.direction_bits[far]
        )
        if not len(nodes):
            continue
        keep = answer_ok[np.asarray(graph.category_set[nodes])]
        owner, nodes, scores = owner[keep], nodes[keep], scores[keep]
        if not len(nodes):
            continue
        at = through[owner]
        composite = middles[at] != middle_factor[at]
        reached_nodes.append(nodes)
        reached_scores.append(np.where(composite, graph.composite_score, scores))
        # and each middle's own edges, once per candidate that reaches it
        # (not once per edge between the two)
        pairs = np.unique(at * len(graph) + nodes)
        reached_nodes.append(pairs % len(graph))
        reached_scores.append(near_score[pairs // len(graph)])

    if not reached_nodes:
        return Candidates(*nothing, reason="no candidate has a path")

    support = np.bincount(
        np.concatenate(reached_nodes),
        np.concatenate(reached_scores),
        minlength=len(graph),
    )
    found = np.flatnonzero(support)
    # Every candidate is scored as one without direct edges, which xCRG
    # halves; the direct query is not narrowed, so a candidate that has them
    # is pinned whatever its score here
    score = support[found] * 0.5
    order = np.argsort(-score, kind="stable")
    limit = max(int(limit), 500)
    if len(order) <= limit:
        return Candidates(
            graph.curies(found[order]),
            len(found),
            len(found),
            float(score[order[-1]]),
            False,
            f"only {len(found)} candidates, no more than the limit of {limit}",
        )
    cut = float(score[order[limit - 1]])
    # and everything the pair's NGD, which is not scored here, could lift
    # above that
    kept = int(np.count_nonzero(score >= cut - graph.ngd_score_factor))
    if kept >= len(order):
        return Candidates(
            graph.curies(found[order]),
            len(found),
            len(found),
            cut,
            False,
            f"every one of {len(found)} candidates is within "
            f"{graph.ngd_score_factor:g} of the {limit}th",
        )
    return Candidates(graph.curies(found[order[:kept]]), len(found), kept, cut, True)

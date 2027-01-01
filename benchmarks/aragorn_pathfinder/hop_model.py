"""The hop scorer: what the bake-off trains to imitate the reranker by a sum.

It reads what the reranker reads of one hop -- both nodes' tokens, the hop's
wording from the first to the second, and the nodes' and the pair's counts --
and gives a number. A path's score is the sum over its hops plus a constant for
its length, on the scale of the reranker's score before the sigmoid.
"""

import numpy as np
import torch
from torch import nn

NODE_STATS, HOP_STATS = 4, 5


class HopScorer(nn.Module):
    def __init__(self, width: int, hidden: int = 128):
        super().__init__()
        stats = 2 * NODE_STATS + HOP_STATS
        self.stats_norm = nn.BatchNorm1d(stats)
        self.first = nn.Linear(3 * width + stats, hidden)
        self.second = nn.Linear(hidden, hidden)
        self.out = nn.Linear(hidden, 1)
        self.length = nn.Parameter(torch.zeros(5))  # by number of hops

    def forward(self, tokens, stats):
        h = nn.functional.gelu(
            self.first(torch.cat([tokens, self.stats_norm(stats)], dim=1))
        )
        h = h + nn.functional.gelu(self.second(h))
        return self.out(h).squeeze(-1)


def hop_inputs(graph, rows, slots, backward):
    """``(tokens, stats)`` of hops given as slots, the nodes whose rows they
    are in, and whether each is walked to that node rather than from it."""
    near, far = rows, graph.neighbors[slots]
    start, end = np.where(backward, far, near), np.where(backward, near, far)
    phrases = graph.slot_phrases[slots, backward.astype(np.int64)]
    tokens = np.concatenate(
        [
            graph.node_tokens[start].astype(np.float32),
            graph.phrase_tokens[phrases],
            graph.node_tokens[end].astype(np.float32),
        ],
        axis=1,
    )
    stats = np.concatenate(
        [graph.node_context[start], graph.node_context[end], graph.slot_context[slots]],
        axis=1,
    )
    return torch.from_numpy(tokens), torch.from_numpy(stats.astype(np.float32))


def path_sums(model, graph, paths):
    """Each path's predicted score, for training through."""
    path, hop = np.nonzero(paths.slots >= 0)
    backward = paths.backward[path, hop]
    rows = np.where(backward, paths.nodes[path, hop + 1], paths.nodes[path, hop])
    each = model(*hop_inputs(graph, rows, paths.slots[path, hop], backward))
    sums = model.length[torch.from_numpy(paths.hops)]
    return sums.index_add(0, torch.from_numpy(path), each)

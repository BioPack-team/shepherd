"""The architecture of the reranker score_paths serves, for benchmarks only.

Copied from ranking-agent/ranking-distillation (MIT, (c) 2025 ranking-agent),
pathfinder_resources/pathfinder_build/reranker.py, less its training and
checkpoint code. The worker loads the trained model as TorchScript from the
embeddings LMDB and never imports this; the benchmark scripts it with random
weights.
"""

import torch
from torch import Tensor, nn

SCALAR_NAMES = [
    "n_hops_scaled",
    "g_cost",
    "g_present",
    "off_backbone_hops",
    "deg_out_max",
    "deg_out_mean",
    "deg_in_max",
    "deg_in_mean",
    "ic_mean",
    "ic_present_frac",
    "edge_count_mean",
    "edge_count_min",
    "pubs_mean",
    "pubs_min",
    "primary_sources_mean",
    "primary_sources_min",
    "distinct_sources_mean",
    "distinct_sources_min",
    "attributes_seen_mean",
    "attributes_seen_min",
]


class PathSequenceScorer(nn.Module):
    """A transformer over ``[CLS] e0 r1 e1 ... rn en`` and a head on [CLS]."""

    def __init__(
        self,
        d_model: int = 256,
        n_heads: int = 4,
        n_layers: int = 4,
        head_hidden: int = 256,
        n_scalars: int = len(SCALAR_NAMES),
        max_positions: int = 64,
    ):
        super().__init__()
        self.d_model = d_model
        self.cls_token = nn.Parameter(torch.randn(d_model) * 0.02)
        self.pos_embed = nn.Parameter(torch.randn(max_positions, d_model) * 0.02)
        self.type_embed = nn.Parameter(torch.randn(2, d_model) * 0.02)
        self.encoder = nn.TransformerEncoder(
            nn.TransformerEncoderLayer(
                d_model=d_model,
                nhead=n_heads,
                dim_feedforward=4 * d_model,
                activation="gelu",
                batch_first=True,
                norm_first=True,
            ),
            num_layers=n_layers,
            enable_nested_tensor=False,
        )
        self.head = nn.Sequential(
            nn.Linear(d_model + n_scalars, head_hidden),
            nn.GELU(),
            nn.LayerNorm(head_hidden),
            nn.Linear(head_hidden, head_hidden),
            nn.GELU(),
            nn.LayerNorm(head_hidden),
            nn.Linear(head_hidden, 1),
        )

    def forward(
        self,
        node_t: Tensor,
        edge_t: Tensor,
        n_hops: Tensor,
        scalars: Tensor,
        metapath_ids: Tensor,
    ) -> Tensor:
        return self.score_tokens(node_t, edge_t, n_hops, scalars, metapath_ids)

    @torch.jit.export
    def score_tokens(
        self,
        node_t: Tensor,
        edge_t: Tensor,
        n_hops: Tensor,
        scalars: Tensor,
        metapath_ids: Tensor,
    ) -> Tensor:
        b, n_nodes, _ = node_t.shape
        seq_len = 1 + n_nodes + edge_t.shape[1]
        h = node_t.new_zeros((b, seq_len, self.d_model))
        h[:, 0] = self.cls_token
        h[:, 1::2] = node_t + self.type_embed[0]
        h[:, 2::2] = edge_t + self.type_embed[1]
        h = h + self.pos_embed[:seq_len]
        positions = torch.arange(seq_len, device=h.device)
        pad_mask = positions.unsqueeze(0) >= (2 * n_hops + 2).unsqueeze(1)
        last = len(self.encoder.layers) - 1
        for i, layer in enumerate(self.encoder.layers):
            if i < last:
                h = layer(h, src_key_padding_mask=pad_mask)
            else:
                x = layer.norm1(h)
                h = (
                    h[:, :1]
                    + layer.self_attn(
                        x[:, :1], x, x, key_padding_mask=pad_mask, need_weights=False
                    )[0]
                )
                h = h + layer.linear2(nn.functional.gelu(layer.linear1(layer.norm2(h))))
        return self.head(torch.cat([h[:, 0], scalars], dim=1)).squeeze(-1)

"""EXPERIMENT ``raw_message``: a finished TRAPI message as an ARAX ``Message``
whose knowledge graph and support graphs stay plain dicts.

xCRG's answer is final TRAPI: after ``connect(action=xcrg)`` ARAX only counts
its results. Converting every attribute of every edge to an ARAX object, and
back, does nothing to it.
"""

from shepherd_utils.arax.ARAX_messenger import ARAXMessenger
from shepherd_utils.arax.openapi_server.models.knowledge_graph import KnowledgeGraph
from shepherd_utils.arax.openapi_server.models.message import Message


class RawKnowledgeGraph(KnowledgeGraph):
    """A knowledge graph of dicts, given back as it is."""

    raw = True

    def to_dict(self) -> dict:
        return {"nodes": self.nodes, "edges": self.edges}


def message_from(message: dict) -> Message:
    small = {
        key: value
        for key, value in message.items()
        if key not in ("knowledge_graph", "auxiliary_graphs")
    }
    out = ARAXMessenger().from_dict(small)
    graph = message.get("knowledge_graph") or {"nodes": {}, "edges": {}}
    for node in graph["nodes"].values():
        node.setdefault("is_set", False)  # the Node model's own default
    out.knowledge_graph = RawKnowledgeGraph(nodes=graph["nodes"], edges=graph["edges"])
    out.auxiliary_graphs = message.get("auxiliary_graphs")
    return out

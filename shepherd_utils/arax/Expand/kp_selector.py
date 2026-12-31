# Ported from RTXteam/RTX @ 9485431, code/ARAX/ARAXQuery/Expand/kp_selector.py.
# Changes from upstream (the class keeps its interface; the internals follow
# docs/ARAX_PORT_BASELINE.md DEC-4, DEC-9, DEC-10 and DEC-12):
#   - no KPInfoCacher / meta-KG pickle: queries go only to infores:retriever
#     (DEC-4), so there is no per-KP meta map to load
#   - kp_urls holds only infores:retriever, at settings.sync_kg_retrieval_url
#   - valid_kps = {infores:retriever}. Upstream's is every KP SmartAPI lists, and the port
#     used to fetch that list (once an hour per process, 1-2 s on the query that met the
#     fetch) only to show each of those KPs as "Skipped" in the query plan (DEC-12). No
#     other KP is ever queried (DEC-4), so the list is no longer fetched and the query
#     plan names only infores:retriever (DEC-35)
#   - get_kps_for_single_hop_qg always returns {infores:retriever}
#   - kp_accepts_single_hop_qg accepts, as ARAX already does for
#     infores:retriever (KPS_SKIP_METAKG_CHECKS)
#   - make_qg_use_supported_prefixes returns the query graph unchanged: no
#     curie-prefix conversion or canonicalization (DEC-9)
#   - the supported-prefix / meta-map helpers are dropped, as nothing calls them
#   - main() is dropped
# See docs/ARAX_PORT_BASELINE.md and shepherd_utils/arax/README.md.
from typing import Optional

from shepherd_utils.arax.ARAX_response import ARAXResponse
from shepherd_utils.arax.BiolinkHelper.biolink_helper import get_biolink_helper
from shepherd_utils.arax.openapi_server.models.query_graph import QueryGraph
from shepherd_utils.arax.RTXConfiguration import RTXConfiguration
from shepherd_utils.config import settings


RTX_CONFIG = RTXConfiguration()
KPS_SKIP_METAKG_CHECKS = {'infores:retriever'}
RETRIEVER_INFORES = "infores:retriever"
SKIPPED_NOT_RETRIEVER_MESSAGE = "Shepherd's ARAX sends every query to infores:retriever"


def _retriever_endpoint() -> str:
    """The Retriever base URL; TRAPIQuerier appends "/query" as it does for any KP."""
    url = settings.sync_kg_retrieval_url.rstrip("/")
    return url[: -len("/query")] if url.endswith("/query") else url


class KPSelector:

    def __init__(self, kg2_mode: bool = False, log: ARAXResponse = ARAXResponse()):
        self.log = log
        self.kg2_mode = kg2_mode
        self.kp_urls = {RETRIEVER_INFORES: _retriever_endpoint()}
        self.kps_excluded_by_version: set[str] = set()
        self.kps_excluded_by_maturity: set[str] = set()
        self.valid_kps = {RETRIEVER_INFORES}
        self.bh = get_biolink_helper()

    def get_kps_for_single_hop_qg(self, qg: QueryGraph) -> Optional[set[str]]:
        """
        Every one-hop query goes to infores:retriever (DEC-4). The other KPs ARAX
        would have considered are marked "Skipped" in the query plan (DEC-12).
        """
        qedge_key = next(qedge_key for qedge_key in qg.edges)
        self.log.debug(f"Selecting KPs to use for qedge {qedge_key}")
        # confirm that the qg is one hop
        if len(qg.edges) > 1:
            self.log.error(f"Query graph can only have one edge, but instead has {len(qg.edges)}.",
                           error_code="UnexpectedQG")
            return None
        for kp in self.valid_kps - {RETRIEVER_INFORES}:
            self.log.update_query_plan(qedge_key, kp, "Skipped", SKIPPED_NOT_RETRIEVER_MESSAGE)
        return {RETRIEVER_INFORES}

    def kp_accepts_single_hop_qg(self, qg: QueryGraph, kp: str) -> Optional[bool]:
        """
        This function determines whether a KP can answer a given one-hop query based on the categories/predicates
        used in the query graph. Retriever is the only KP queried, and ARAX skips meta-KG checks for it.
        """
        self.log.debug(f"Verifying that {kp} can answer this kind of one-hop query")
        # Confirm that the qg is one-hop
        if len(qg.edges) > 1:
            self.log.error(f"Query graph can only have one edge, but instead has {len(qg.edges)}.",
                           error_code="UnexpectedQG")
            return None
        return kp in KPS_SKIP_METAKG_CHECKS

    def make_qg_use_supported_prefixes(self, qg: QueryGraph, kp_name: str, log: ARAXResponse) -> Optional[QueryGraph]:
        # DEC-9: data and incoming queries are assumed normalized; no conversion.
        return qg

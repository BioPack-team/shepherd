# Ported from RTXteam/RTX @ 9485431, code/ARAX/ARAXQuery/ARAX_query.py.
# Changes from upstream:
#   - import paths / sys.path hacks only (including class-name strings)
#   - ARAXQueryTracker and ResponseCache are Shepherd stand-ins (ARAX_query_tracker.py,
#     ResponseCache/response_cache.py): no MySQL tracker or concurrency limit, and
#     storing a response only assigns its id and envelope.id; the caller saves it.
#     ARAXQuery(response_id=...) passes the id to use (DEC-3, DEC-14)
#   - stored-response URLs are {settings.server_url}/arax/response/{id} (DEC-3): the
#     message_uris match for a local response, the 'stored with id' log line, and
#     the response=false return
#   - ARAXResponse.output is not switched to STDERR at import (Shepherd has its own
#     logging; the response log is unchanged)
#   - TRAPI 2.0: the envelope carries the query's `parameters` from the start (the Response
#     repeats them; Expand reads bypass_cache there; parameters.log_level filters the streamed log lines, see below,
#     while a 1.x top-level log_level stays ignored, ORC-05); the envelope ARAX answers with is made
#     2.0-valid when query() returns (no nulls, and none of the empty containers 2.0
#     forbids, e.g. the in-memory Analysis of an edgeless result, which has no bindings);
#     the incoming QG's qedges may carry 2.0 `constraints` (not 1.x attribute_constraints /
#     qualifier_constraints); stream heartbeats carry an RFC 3339 timestamp with offset
#   - a TRAPI qnode with a name and no ids is resolved to ids (resolve_qnode_names), as ARAXi's
#     add_qnode(name=...) resolves a name; upstream accepts the name but ignores it (D-25)
#   - TRAPI 2.0: a message the plan starts from (the query's own, or one loaded by message_uris)
#     gets back the empty auxiliary_graphs / knowledge_graph.edges 2.0 omits
#     (restore_empty_containers), which the actions (e.g. filter_results' prune_kg) expect
#   - removed as dead code (DEC-5): the RTXKG2 mode (E-5), the ARAXFilter import and the
#     filter and fetch_message DSL commands (E-4, E-6), the `if False:` block,
#     query_tracker_reset(), limit_message() and stringify_dict() (no callers)
#   - from upstream trapi2.0 (9782bf6a, 07195cce): a qnode's is_set / set_id are obsolete
#     (UnknownQNodeProperty, with a migration hint); sets are set_interpretation COLLATE (DEC-24)
#   - ARAX's UI still sends is_set, so is_set false is dropped and is_set true is read as COLLATE;
#     upstream's API drops both without a word (DEC-39)
#   - from upstream trapi2.0 (07195cce; DEC-26): a qedge's relation, predicate,
#     attribute_constraints and qualifier_constraints are obsolete (UnknownQEdgeProperty, with
#     a migration hint). A qnode's name stays accepted and resolved (D-25), unlike upstream
#   - from upstream trapi2.0: a QG with neither edges nor paths (node-only, valid 2.0) is a
#     MissingQEdgeAndQPath error with HTTP 501, since Retriever needs an edge (DEC-23)
#   - from upstream trapi2.0 (775b97a1): asynchronous_query records any other uncaught exception as an
#     UncaughtError and still sets DONE, so query_return_stream ends; query_return_message records it
#     and closes the tracker entry before re-raising
#   - from upstream trapi2.0 (07195cce, 43e2a643): a qedge predicate that is not a Biolink predicate is
#     InvalidPredicate (400), a constraints.qualifiers type that is not a Biolink qualifier slot is
#     InvalidQualifier (422) (_get_valid_biolink_predicates / _get_valid_biolink_qualifier_types). The
#     Biolink model YAML is BiolinkHelper's cached copy in arax_biolink_cache_path(), read only when a
#     query has a qualifier constraint; if it can't be loaded (e.g. the download fails), only the
#     qualifier-type check is skipped, with a warning. A QG whose edges are null (paths only) skips the
#     qedge checks
#   - from upstream trapi2.0 (2f78aa95): a warning when parameters.tiers is not [0] (ARAX answers from
#     Tier 0 only); query_return_stream leaves out the log lines below parameters.log_level
#     (_requested_log_level_rank / _log_entry_is_wanted). The envelope's logs are not filtered here:
#     the arax worker filters ARAX's log entries by the query's log level when it stores them
#   - from upstream trapi2.0 (18ae5be1): kp_timeout, prune_threshold and return_minimal_metadata (and
#     the interpreter's max_pathfinder_paths / max_path_length) are read from the query's
#     additional_properties. Shepherd also reads the legacy query_options, merged into
#     envelope.additional_properties (not serialized) with additional_properties winning; the response
#     still carries query_options (actions, query_plan), as before
#   - from upstream trapi2.0 (6098d6ec, #2913): the NodeSynonymizer debug line logs
#     resolve_name_resolver_url(), not the NAME_RESOLVER_URL fallback
#   - from upstream master (7efb2b457; DEC-38): a qnode with set_interpretation MANY or ALL is an
#     UnsupportedSetInterpretation error, since ARAX does no set logic and Retriever has none either
#   - from upstream master (7efb2b457): a workflow the translator rejects keeps the translator's own error
#     code (upstream 9485431 reported UnhandledError), a null `operations` beside a workflow is an absent
#     one, and the Response echoes the workflow. Here `operations` is always a dict or null (upstream's can
#     be a model), and the echo is the query's own list, not a list of ResponseWorkflowInner models
#   - from upstream master (7efb2b457): Expand's settings (kp_timeout, prune_threshold,
#     return_minimal_metadata) are kept on response.expand_settings, because a plan without an input
#     message starts a new envelope, which has no additional_properties
#   - from upstream master (7efb2b457): parameters.timeout is Expand's kp_timeout, unless the query names
#     one. Only for a stream_progress query, which is how the ARAX UI calls (DEC-40); for the others it
#     stays TRAPI's time to wait for the whole Response
#   - query_return_stream checks for an already finished response before it starts the query thread, so a
#     query that finishes at once still streams its log and envelope (upstream streams nothing)
# See docs/ARAX_PORT_BASELINE.md and shepherd_utils/arax/README.md.
import copy
import sys
import os
import math
import json
import re
import time
from datetime import datetime
import traceback
import threading
import requests
import gc
import contextlib
import functools
import yaml

from shepherd_utils.arax.ARAX_response import ARAXResponse
from shepherd_utils.arax.actions_parser import ActionsParser
from shepherd_utils.arax.ARAX_query_graph_interpreter import ARAXQueryGraphInterpreter
from shepherd_utils.arax.ARAX_messenger import ARAXMessenger
from shepherd_utils.arax.ARAX_ranker import ARAXRanker
from shepherd_utils.arax.operation_to_ARAXi import WorkflowToARAXi
from shepherd_utils.arax.ARAX_query_tracker import ARAXQueryTracker
from shepherd_utils.arax.result_transformer import ResultTransformer
# Imported here instead of inside execute_processing_plan, which runs in
# per-query threads. See ARAX issue 2794.
from shepherd_utils.arax.ARAX_expander import ARAXExpander
from shepherd_utils.arax.ARAX_overlay import ARAXOverlay
from shepherd_utils.arax.ARAX_filter_kg import ARAXFilterKG
from shepherd_utils.arax.ARAX_resultify import ARAXResultify
from shepherd_utils.arax.ARAX_filter_results import ARAXFilterResults
from shepherd_utils.arax.ARAX_infer import ARAXInfer
from shepherd_utils.arax.ARAX_connect import ARAXConnect

from shepherd_utils.arax.openapi_server.models.response import Response
from shepherd_utils.arax.openapi_server.models.message import Message
from shepherd_utils.arax.openapi_server.models.operations import Operations

from shepherd_utils.arax.RTXConfiguration import RTXConfiguration

from shepherd_utils.arax.ResponseCache.response_cache import ResponseCache, response_url  #noqa: E402

# NodeSynonymizer lives in a sibling directory. Add it to the path the same
# way as the imports above so query() can read its configured endpoint URLs
# for the diagnostic log line. Imported once here at module load, so no import
# runs per query (issue #2833).
from shepherd_utils.arax.NodeSynonymizer.node_synonymizer import NodeSynonymizer  #noqa: E402

def eprint(*args, **kwargs): print(*args, file=sys.stderr, **kwargs)



null_context_manager = contextlib.nullcontext()


_LOG_LEVEL_RANKS = {'DEBUG': 10, 'INFO': 20, 'WARNING': 30, 'ERROR': 40}


def _requested_log_level_rank(envelope) -> int | None:
    """The rank of the query's parameters.log_level ("the least critical level of logs to return"), or None"""
    parameters = getattr(envelope, 'parameters', None)
    # Shepherd: the envelope's parameters are the query's dict (upstream: a QueryParameters model)
    log_level = parameters.get('log_level') if isinstance(parameters, dict) else getattr(parameters, 'log_level', None)
    if log_level is None:
        return None
    return _LOG_LEVEL_RANKS.get(str(getattr(log_level, 'value', log_level)).upper())


def _log_entry_is_wanted(log_entry, min_rank: int | None) -> bool:
    if min_rank is None:
        return True
    level = log_entry.get('level') if isinstance(log_entry, dict) else getattr(log_entry, 'level', None)
    rank = _LOG_LEVEL_RANKS.get(str(getattr(level, 'value', level)).upper())
    return rank is None or rank >= min_rank


@functools.lru_cache(maxsize=1)
def _get_valid_biolink_predicates() -> frozenset:
    """All predicates (including mixins) in ARAX's current Biolink version"""
    from shepherd_utils.arax.BiolinkHelper.biolink_helper import get_biolink_helper
    return frozenset(get_biolink_helper().get_descendants("biolink:related_to"))


@functools.lru_cache(maxsize=1)
def _get_valid_biolink_qualifier_types() -> frozenset:
    """All qualifier slots (e.g. biolink:object_aspect_qualifier) in ARAX's current Biolink version"""
    # Shepherd: the Biolink model YAML is the one BiolinkHelper caches in arax_biolink_cache_path()
    # (downloaded there if it is missing), not a copy beside the code
    from shepherd_utils.arax.BiolinkHelper.biolink_helper import get_biolink_helper
    biolink_helper = get_biolink_helper()
    biolink_helper.download_biolink_model()
    with open(biolink_helper.biolink_model_file_path) as model_file:
        slots = yaml.safe_load(model_file)['slots']

    def is_qualifier(slot_name):
        seen = set()
        while slot_name and slot_name not in seen:
            if slot_name == 'qualifier':
                return True
            seen.add(slot_name)
            slot_name = (slots.get(slot_name) or {}).get('is_a')
        return False

    return frozenset(f"biolink:{name.replace(' ', '_')}" for name in slots if name != 'qualifier' and is_qualifier(name))


def _drop_empty_bindings(bindings):
    """A TRAPI 2.0 binding lists at least one id: drop the ones left with none."""
    if not bindings:
        return None
    for key in [key for key, binding in bindings.items() if not binding.ids]:
        del bindings[key]
    return bindings or None


def _finalizing_trapi2_envelope(query_method):
    """ARAXQuery.query, then TRAPI 2.0's envelope rules (Shepherd addition): repeat
    the query's parameters, and no nulls / forbidden empties. Also when query()
    raises (the exception propagates as upstream's does), since the envelope
    built so far is still what is returned."""
    @functools.wraps(query_method)
    def query(self, query, *args, **kwargs):
        try:
            return query_method(self, query, *args, **kwargs)
        finally:
            response = self.response
            if response is not None and response.envelope is not None:
                parameters = query.get('parameters') if isinstance(query, dict) else None
                finalize_trapi2_envelope(response.envelope, parameters)
    return query


def restore_empty_containers(message):
    """The empty containers TRAPI 2.0 omits, as upstream's in-memory messages carry them."""
    if message.auxiliary_graphs is None:
        message.auxiliary_graphs = {}
    if message.knowledge_graph is not None and message.knowledge_graph.edges is None:
        message.knowledge_graph.edges = {}
    return message


def finalize_trapi2_envelope(envelope, parameters=None):
    """Make ARAX's Response envelope valid TRAPI 2.0, in place (Shepherd addition).

    ARAX works on its models the way upstream does, which leaves some containers
    empty that TRAPI 2.0 forbids to be empty; Model.to_dict() already omits None.
    This also repeats the query's `parameters`, which a 2.0 server MUST do.
    """
    if parameters is not None:
        envelope.parameters = parameters
    if not envelope.logs:
        envelope.logs = None
    message = envelope.message
    if message is None:
        return envelope
    if not message.auxiliary_graphs:
        message.auxiliary_graphs = None
    query_graph = message.query_graph
    if query_graph is not None:
        if not query_graph.nodes:
            message.query_graph = None
        else:
            for qnode in query_graph.nodes.values():
                for attribute_name in ('ids', 'categories', 'constraints'):
                    if getattr(qnode, attribute_name, None) is not None and not getattr(qnode, attribute_name):
                        setattr(qnode, attribute_name, None)
            for qedge in (query_graph.edges or {}).values():
                if qedge.predicates is not None and not qedge.predicates:
                    qedge.predicates = None
                constraints = qedge.constraints
                if constraints is not None:
                    for attribute_name in ('attributes', 'qualifiers'):
                        if getattr(constraints, attribute_name) is not None and not getattr(constraints, attribute_name):
                            setattr(constraints, attribute_name, None)
                    if all(getattr(constraints, attribute_name) is None for attribute_name in constraints.openapi_types):
                        qedge.constraints = None
            if not query_graph.edges:
                query_graph.edges = None
            if not query_graph.paths:
                query_graph.paths = None
    for result in message.results or []:
        if result.node_bindings:
            _drop_empty_bindings(result.node_bindings)
        analyses = []
        for analysis in result.analyses or []:
            analysis.edge_bindings = _drop_empty_bindings(analysis.edge_bindings)
            analysis.path_bindings = _drop_empty_bindings(analysis.path_bindings)
            if not analysis.support_graphs:
                analysis.support_graphs = None
            if analysis.edge_bindings or analysis.path_bindings:
                analyses.append(analysis)
        result.analyses = analyses or None
    if message.knowledge_graph is not None and message.knowledge_graph.edges:
        for edge in message.knowledge_graph.edges.values():
            if edge.qualifiers is not None and not edge.qualifiers:
                edge.qualifiers = None
            for source in edge.sources or []:
                for attribute_name in ('upstream_resource_ids', 'source_record_urls'):
                    if getattr(source, attribute_name, None) is not None and not getattr(source, attribute_name):
                        setattr(source, attribute_name, None)
    return envelope


class response_locking(ARAXResponse):
    def __init__(self, lock: threading.Lock):
        self.lock = lock
        super().__init__()

    def __add_message(self, message, level, code=None):
        with self.lock:
            super()._add_message(message, level, code)

class ARAXQuery:

    #### Constructor
    def __init__(self, response_id=None):
        self.response = None
        self.message = None
        self.rtxConfig = RTXConfiguration()
        self.lock = None
        # The id the response is stored under (ResponseCache.add_new_response)
        self.store_response_id = response_id

    def handle_memory_error(self, e):
        with self.lock if self.lock is not None else null_context_manager:
            self.response.envelope.message.results = []
        gc.collect()
        print("[asynchronous_query]: " + repr(e), file=sys.stderr)
        with self.lock if self.lock is not None else null_context_manager:
            self.response.error("ARAX ran out of memory during query processing; no results will be returned for this query")

    def query_return_stream(self, query, mode='ARAX'):

        main_query_thread = threading.Thread(target=self.asynchronous_query, args=(query,mode,))
        self.lock = threading.Lock()
        # Shepherd: checked before the thread starts. Upstream checks after, so a query that is done at once
        # streams nothing, not even its envelope
        already_done = self.response is not None and "DONE" in self.response.status
        main_query_thread.start()

        if not already_done:

            # Sleep until a response object has been created
            have_response = False
            while not have_response:
                with self.lock:
                    have_response = (self.response is not None)
                if not have_response:
                    time.sleep(0.1)

            try:
                i_message = 0
                with self.lock:
                    n_messages = len(self.response.messages)
                query_plan_counter = 0
                idle_ticks = 0.0
                pid = None

                self.response.debug("In query_return_stream")

                response_status_says_done = False
                while not response_status_says_done:
                    with self.lock:
                        response_status_says_done = ("DONE" in self.response.status)
                    if response_status_says_done:
                        break
                    with self.lock:
                        n_messages = len(self.response.messages)
                    while i_message < n_messages:
                        with self.lock:
                            i_message_obj = self.response.messages[i_message].copy()
                            min_log_rank = _requested_log_level_rank(self.response.envelope)
                        if _log_entry_is_wanted(i_message_obj, min_log_rank):
                            yield(json.dumps(i_message_obj, allow_nan=False) + "\n")
                        i_message += 1
                        idle_ticks = 0.0

                    if pid is None:
                        pid = os.getpid()
                        authorization = str(hash('Pickles' + str(pid)))
                        yield(json.dumps( { "pid": pid, "authorization": authorization } )+"\n")

                    #### Also emit any updates to the query_plan
                    with self.lock:
                        self_query_plan_counter = self.response.query_plan['counter']
                    if query_plan_counter < self_query_plan_counter:
                        query_plan_counter = self_query_plan_counter
                        with self.lock:
                            self_response_query_plan = self.response.query_plan.copy()
                        yield(json.dumps(self_response_query_plan, allow_nan=False, sort_keys=True) + "\n")
                        idle_ticks = 0.0
                    time.sleep(0.2)
                    idle_ticks += 0.2
                    if idle_ticks > 180.0:
                        timestamp = str(datetime.now().astimezone().isoformat())
                        yield json.dumps({ 'timestamp': timestamp, 'level': 'DEBUG', 'code': '', 'message': 'Query is still progressing...' }) + "\n"
                        idle_ticks = 0.0
            except MemoryError as e:
                self.handle_memory_error(e)

                # #### If there are any more logging messages in the queue, send them first
            n_messages = len(self.response.messages)
            min_log_rank = _requested_log_level_rank(self.response.envelope)
            while i_message < n_messages:
                if _log_entry_is_wanted(self.response.messages[i_message], min_log_rank):
                    yield(json.dumps(self.response.messages[i_message], allow_nan=False) + "\n")
                i_message += 1

            #### Also emit any updates to the query_plan
            self_response_query_plan_counter = self.response.query_plan['counter']
            if query_plan_counter < self_response_query_plan_counter:
                query_plan_counter = self_response_query_plan_counter
                yield(json.dumps(self.response.query_plan, allow_nan=False, sort_keys=True) + "\n")

            # Remove the little DONE flag the other thread used to signal this thread that it is done
            self.response.status = re.sub('DONE,', '', self.response.status)

            #### Switch OK to Success for TRAPI compliance
            if self.response.envelope.status == 'OK':
                self.response.envelope.status = 'Success'

            # Stream the resulting message back to the client
            try:
                msg_str = json.dumps(self.response.envelope.to_dict(),
                                     allow_nan=False,
                                     sort_keys=True) + "\n"
            except ValueError as v:
                self.response.envelope.message.results = []
                self.response.envelope.message.auxiliary_graphs = None
                self.response.envelope.message.knowledge_graph = {'edges': dict(), 'nodes': dict()}
                self.response.envelope.status = 'ERROR'
                error_message_str = f"error dumping result to JSON: {str(v)}"
                self.response.error(error_message_str)
                eprint(error_message_str)
                msg_str = json.dumps(self.response.envelope.to_dict(),
                                     sort_keys=True) + "\n"
            yield msg_str

        # Wait until both threads rejoin here and the return
        main_query_thread.join()
        self.track_query_finish()
        return


    def asynchronous_query(self,query, mode='ARAX'):

        try:
            #### Define a new response object if one does not yet exist
            with self.lock:
                have_response = self.response is not None
            if not have_response:
                new_response = response_locking(self.lock)
                with self.lock:
                    self.response = new_response

            self.response.debug("in asynchronous_query")

            #### Execute the query
            self.query(query, mode=mode, origin='API')

        except MemoryError as e:
            self.handle_memory_error(e)
        except Exception as error:
            # Record the error so the streaming thread sees DONE and the tracker entry gets closed,
            # rather than the stream waiting forever on a thread that has died
            self.response.error(f"An uncaught error occurred: {error}: {traceback.format_exc()}", error_code="UncaughtError")


        # Insert a little flag into the response status to denote that this thread is done
        with self.lock:
            self.response.status = f"DONE,{self.response.status}"

        return


    ########################################################################################
    def query_return_message(self, query, mode='ARAX'):

        self.response = ARAXResponse()
        response = self.response
        response.debug("in query_return_message")

        try:
            self.query(query, mode=mode, origin='API')
        except Exception as error:
            # Close this query's tracker entry before re-raising, otherwise it stays "started"
            # and holds one of the client's concurrent-query slots until the server restarts
            response.error(f"An uncaught error occurred: {error}: {traceback.format_exc()}", error_code="UncaughtError")
            self.track_query_finish()
            raise

        #### If the query ended in an error, copy the error to the envelope
        if response.status != 'OK':
            response.envelope.status = response.error_code
            response.envelope.description = response.message
            if hasattr(response,'http_status'):
                response.envelope.http_status = response.http_status
            self.track_query_finish()
            return response.envelope

        if mode == 'asynchronous':
            attributes = {
                'status': 'Running Async',
                'message_id': None,
                'message_code': 'Running',
                'code_description': 'Query running via /asyncquery (parent)'
            }
            query_tracker = ARAXQueryTracker()
            if hasattr(self.response, 'job_id'):
                query_tracker.update_tracker_entry(self.response.job_id, attributes)
        else:
            self.track_query_finish()
            #### Switch OK to Success for TRAPI compliance
            response.envelope.status = 'Success'


        return response.envelope


    ########################################################################################
    def track_query_finish(self):

        query_tracker = ARAXQueryTracker()
        try:
            response_id = self.response.response_id
        except (AttributeError, TypeError):
            response_id = None

        attributes = {
            'status': 'Completed',
            'message_id': response_id,
            'message_code': self.response.error_code,
            'code_description': self.response.message
        }

        if hasattr(self.response, 'job_id'):
            query_tracker.update_tracker_entry(self.response.job_id, attributes)
        else:
            # Sometimes we finish without a job_id having been created, and that's okay
            pass



    ########################################################################################
    @_finalizing_trapi2_envelope
    def query(self, query, mode='ARAX', origin='local'):

        #### Create the skeleton of the response
        response = self.response
        if response is None:  # At this point in the code, the response should only be
                              # None in regression tests that call ARAXQuery.query() directly
            response = ARAXResponse()
            self.response = response

        #### Announce the launch of query()
        #### Note that setting ARAXResponse.output = 'STDERR' means that we get noisy output to the logs
        response.info(f"{mode} Query launching on incoming Query")
        response.debug(f"RTXConfiguration says maturity={self.rtxConfig.maturity}, "
                       f"current_branch={self.rtxConfig.current_branch_name}, "
                       f"is_itrb_instance={self.rtxConfig.is_itrb_instance}, "
                       f"arax_version={self.rtxConfig.arax_version}, "
                       f"trapi_version={self.rtxConfig.trapi_version}")

        #### Log which SRI endpoints NodeSynonymizer is wired to, next to the
        #### RTXConfiguration line above. The Node Normalizer and Name Resolver
        #### URLs follow the deployment tier (issues #2833 / #2913 / #2585), so
        #### this shows the exact endpoints this instance will call. Resolving
        #### reads the RTXConfiguration singleton and makes no network call.
        response.debug(f"NodeSynonymizer says "
                       f"NODE_NORMALIZER_URL={NodeSynonymizer.resolve_node_normalizer_url()}, "
                       f"NAME_RESOLVER_URL={NodeSynonymizer.resolve_name_resolver_url()}")

        #### Create an empty envelope
        messenger = ARAXMessenger()
        messenger.create_envelope(response)

        #### Preserve the query_options
        if 'query_options' in query and query['query_options'] is not None:
            response.envelope.query_options = query['query_options']
        else:
            response.envelope.query_options = {}

        #### TRAPI 2.0: the query's parameters (the Response repeats them; Expand reads bypass_cache there)
        if 'parameters' in query and query['parameters'] is not None:
            response.envelope.parameters = query['parameters']
            #### ARAX only queries Tier 0 (by design), so say so if the query asked for other tiers
            requested_tiers = query['parameters'].get('tiers') if isinstance(query['parameters'], dict) else None
            if requested_tiers is not None and list(requested_tiers) != [0]:
                response.warning(f"ARAX only answers queries using Tier 0 data; ignoring the requested tiers {requested_tiers}")

        #### Need to put certain input Query parameters into query_options to later use by Expand et al.
        if 'return_minimal_metadata' in query:
            response.envelope.query_options['return_minimal_metadata'] = query['return_minimal_metadata']

        #### The options ARAX reads (kp_timeout, prune_threshold, return_minimal_metadata, max_pathfinder_paths,
        #### max_path_length): upstream trapi2.0 reads them from the query's additional_properties; Shepherd also
        #### reads the legacy query_options (additional_properties wins), and the response keeps query_options
        response.envelope.additional_properties = dict(response.envelope.query_options)
        if isinstance(query.get('additional_properties'), dict):
            response.envelope.additional_properties.update(query['additional_properties'])

        #### Settings that Expand reads. Kept off the envelope: a plan with no input message starts a new one
        response.expand_settings = dict(response.envelope.additional_properties)
        #### A stream_progress query's parameters.timeout is the per-KP timeout (rounded up to whole seconds)
        if query.get('stream_progress') and response.envelope.parameters:
            timeout = response.envelope.parameters.get('timeout')
            try:
                kp_timeout = 0 if isinstance(timeout, bool) else math.ceil(float(timeout))
            except (TypeError, ValueError, OverflowError):  # none given, not a number, NaN or infinity
                kp_timeout = 0
            if kp_timeout > 0:
                response.expand_settings.setdefault('kp_timeout', kp_timeout)

        #### If a submitter came in, reflect that back into the response
        if "callback" in query and query['callback'] is not None and query['callback'].startswith('http://localhost:8000/ars/'):
            response.envelope.submitter = 'ARS'
        elif 'submitter' in query:
            response.envelope.submitter = query['submitter']
        else:
            if "callback" in query and query['callback'] is not None:
                match = re.match(r'http[s]://(.+?)/',query['callback'])
                if match:
                    response.envelope.submitter = match.group(1)
                else:
                    response.envelope.submitter = '?'
            else:
                response.envelope.submitter = '?'

        #### Create an entry to track this query
        job_id = None
        if origin == 'API':
            query_tracker = ARAXQueryTracker()
            if 'remote_address' in query and query['remote_address'] is not None:
                remote_address = query['remote_address']
            else:
                remote_address = '????'
            attributes = { 'submitter': response.envelope.submitter, 'input_query': query, 'remote_address': remote_address }
            job_id = query_tracker.create_tracker_entry(attributes)

            if job_id == -999:
                response.error("Query could not be run due to exceeded limits", error_code="OverLimit", http_status=429)
                return response

        response.job_id = job_id

        try:
            #### Determine a plan for what to do based on the input
            #eprint(json.dumps(query, indent=2, sort_keys=True))
            result = self.examine_incoming_query(query, mode=mode)
            if result.status != 'OK':
                return response
            query_attributes = result.data

            #### Convert the message from dicts to objects
            if 'message' in query:
                response.debug("Deserializing message")
                query['message'] = ARAXMessenger().from_dict(query['message'])

            # If there is a workflow, translate it to ARAXi and append it to the operations actions list
            if "have_workflow" in query_attributes:
                if query['message'].query_graph is None:
                    response.error("Cannot have a workflow with an null query_graph", error_code="MissingQueryGraph")
                    return response

                try:
                    self.convert_workflow_to_ARAXi(query)
                except Exception as error:
                    if response.status != 'OK':
                        return response  # the translator already reported the problem with its own error code
                    exception_type, exception_value, exception_traceback = sys.exc_info()
                    response.error(f"An unhandled error occurred: {error}: {repr(traceback.format_exception(exception_type, exception_value, exception_traceback))}", error_code="UnhandledError")
                    return response
                query_attributes["have_operations"] = True
                #### Echo the workflow in the Response (TRAPI)
                response.envelope.workflow = query['workflow']

            # #### If we have a query_graph in the input query
            if "have_query_graph" in query_attributes and "have_operations" not in query_attributes:

                response.envelope.message.query_graph = query['message'].query_graph

                #### Run the QueryGraph through the QueryGraphInterpreter and to generate ARAXi
                response.info("Found input query_graph. Interpreting it and generating ARAXi processing plan to answer it")
                interpreter = ARAXQueryGraphInterpreter()
                interpreter.translate_to_araxi(response)
                if response.status != 'OK':
                    return response
                query['operations'] = {}
                query['operations']['actions'] = result.data['araxi_commands']

                query_attributes['have_operations'] = True


            #### If we have operations, execute them
            if "have_operations" in query_attributes:
                response.info("Found input processing plan. Sending to the ProcessingPlanExecutor")
                result = self.execute_processing_plan(query, mode=mode)

            #### This used to support canned queries, but no longer does
            else:
                response.error("Unable to determine ARAXi to execute. Error Q213", error_code="UnknownError")

        except MemoryError as e:
            self.handle_memory_error(e)

        return response


    #######################################################################################
    def examine_incoming_query(self, query, mode='ARAX'):

        response = self.response
        response.info("Examine input Query for needed information for dispatch")
        #eprint(query)

        #### Check to see if there's an operations processing plan
        if 'operations' in query and query['operations'] is not None:
            response.data["have_operations"] = 1

        #### Check to see if there's a workflow processing plan
        if 'workflow' in query and query['workflow'] is not None:
            response.data["have_workflow"] = 1

        #### Check to see if there's a query message to process
        if 'message' in query and query['message'] is not None:
            response.data["have_message"] = 1

            #### Check if there is a query_graph
            if "query_graph" in query["message"] and query["message"]["query_graph"] is not None:
                response.data["have_query_graph"] = 1
                self.validate_incoming_query_graph(query["message"])
                if response.status == 'OK':
                    self.resolve_qnode_names(query["message"])

        #### Check to see if there is at least a message or a operations
        if "have_message" not in response.data and "have_operations" not in response.data:
            response.error("No message or operations present in Query", error_code="NoQueryMessageOrOperations")
            return response

        # #### FIXME Need to do more validation and tidying of the incoming message here or somewhere


        #### If we got this far, then everything seems to be good enough to proceed
        return response


    #######################################################################################
    def convert_workflow_to_ARAXi(self, query):

        response = self.response
        response.info("Converting workflow elements to ARAXi")

        # Convert the TRAPI workflow into ARAXi
        converter = WorkflowToARAXi()
        araxi = converter.translate(query['workflow'], query['message'].query_graph.to_dict(), response)
        # The translation returns a list of ARAXi commands. If this list is empty, something went wrong
        # When convert_workflow_to_ARAXi is called, it's wrapped in a try/except, so raise an Exception to indicate
        # that something went wrong
        if not araxi:
            if response.status == 'OK':  # keep a more specific error the translator already reported
                response.error("Unable to translate workflow into ARAXi", error_code="TranslationFailed")
            raise Exception

        # If there are not already operations, create empty stubs
        if query.get('operations') is None:
            query['operations'] = {}
        if not query['operations'].get('actions'):
            query['operations']['actions'] = []

        # Append the new workflow-based ARAXi onto the end of the existing actions if there are any
        query['operations']['actions'].extend(araxi)

        return response


    ############################################################################################
    def validate_incoming_query_graph(self,message):

        response = self.response
        response.info("Validating the input query graph")

        # Define allowed qnode and qedge attributes to check later
        allowed_qnode_attributes = { 'ids': 1, 'categories':1, 'set_interpretation': 1, 'member_ids': 1, 'option_group_id': 1, 'name': 1, 'constraints': 1 }
        allowed_qedge_attributes = { 'predicates': 1, 'subject': 1, 'object': 1, 'option_group_id': 1, 'exclude': 1, 'constraints': 1, 'knowledge_type': 1 }

        # Properties from older TRAPI versions that are no longer valid, with migration hints
        obsolete_qnode_attributes = { 'is_set': "use 'set_interpretation': 'COLLATE' instead",
                                      'set_id': "it was removed; for a set query, put the set UUID in 'ids' and its members in 'member_ids'" }
        obsolete_qedge_attributes = { 'predicate': "it should be plural 'predicates' (TRAPI 1.4 and higher)",
                                      'attribute_constraints': "use 'constraints.attributes' instead",
                                      'qualifier_constraints': "use 'constraints.qualifiers' instead",
                                      'relation': "it was removed from the TRAPI QEdge schema" }

        #### Shepherd (DEC-39): ARAX's UI puts the 1.x is_set on every node of its graph editor. False is the
        #### default, so it is dropped; true is what 2.0 calls COLLATE. Any other is_set is an error below
        for qnode in message['query_graph']['nodes'].values():
            if qnode.get('is_set') is False:
                del qnode['is_set']
            elif qnode.get('is_set') is True and qnode.get('set_interpretation') in (None, 'COLLATE'):
                del qnode['is_set']
                qnode['set_interpretation'] = 'COLLATE'

        #### Loop through nodes checking the attributes
        for id,qnode in message['query_graph']['nodes'].items():
            for attr in qnode:
                if attr in obsolete_qnode_attributes:
                    response.error(f"QueryGraph node '{id}' has an obsolete property '{attr}', which is not valid in TRAPI 2.0: {obsolete_qnode_attributes[attr]}. Your query may be from an older TRAPI version and should be migrated to TRAPI 2.0", error_code="UnknownQNodeProperty")
                    return response
                if attr not in allowed_qnode_attributes:
                    response.error(f"QueryGraph node '{id}' has an unexpected property '{attr}'. This property is not understood and therefore processing is halted, rather than answer an incompletely understood query", error_code="UnknownQNodeProperty")
                    return response
            #### ARAX answers BATCH and COLLATE queries; it doesn't implement set queries (x-trapi multicuriequery: false)
            if qnode.get('set_interpretation') in ('MANY', 'ALL'):
                response.error(f"QueryGraph node '{id}' has set_interpretation '{qnode['set_interpretation']}', but ARAX "
                               f"does not support MANY or ALL set queries. Use BATCH (the default) or COLLATE.",
                               error_code="UnsupportedSetInterpretation")
                return response

        #### Check to ensure that either edges EOR paths is present. A node-only QueryGraph is valid TRAPI 2.0,
        #### but ARAX can't answer it (Retriever needs at least one edge), so it is "Not Implemented" (501)
        if not message['query_graph'].get('edges') and not message['query_graph'].get('paths'):
            response.error("QueryGraph has no 'edges' or 'paths'. Node-only queries are valid TRAPI 2.0, but ARAX does not "
                           "support them: at least one edge or path must be present.", error_code="MissingQEdgeAndQPath",
                           http_status=501)
            return response

        #### Loop through edges checking the attributes
        if message['query_graph'].get('edges'):
            for id,qedge in message['query_graph']['edges'].items():
                for attr in qedge:
                    if attr not in allowed_qedge_attributes:
                        if attr in obsolete_qedge_attributes:
                            response.error(f"QueryGraph edge '{id}' has an obsolete property '{attr}', which is not valid in TRAPI 2.0: {obsolete_qedge_attributes[attr]}. Your query may be from an older TRAPI version and should be migrated to TRAPI 2.0", error_code="UnknownQEdgeProperty")
                        else:
                            response.error(f"QueryGraph edge '{id}' has an unexpected property '{attr}'. This property is not understood and therefore processing is halted, rather than answer an incompletely understood query", error_code="UnknownQEdgeProperty")
                        return response

            #### Check that predicates and qualifier types are real Biolink terms
            valid_predicates = _get_valid_biolink_predicates()
            valid_qualifier_types = None
            skip_qualifier_check = False
            for id,qedge in message['query_graph']['edges'].items():
                for predicate in qedge.get('predicates') or []:
                    if predicate not in valid_predicates:
                        response.error(f"QueryGraph edge '{id}' has predicate '{predicate}', which is not a Biolink predicate", error_code="InvalidPredicate", http_status=400)
                        return response
                constraints = qedge.get('constraints') or {}
                for qualifier_set in constraints.get('qualifiers') or []:
                    for qualifier_type in qualifier_set or {}:
                        # Shepherd: the Biolink model YAML is read only when a query has a qualifier constraint.
                        # If it can't be read (e.g. the download fails), only this check is skipped, with a warning
                        if skip_qualifier_check:
                            continue
                        if valid_qualifier_types is None:
                            try:
                                valid_qualifier_types = _get_valid_biolink_qualifier_types()
                            except Exception as error:
                                response.warning(f"Could not load the Biolink model to validate qualifier types "
                                                 f"({type(error).__name__}: {error}); skipping the qualifier type check")
                                skip_qualifier_check = True
                                continue
                        if qualifier_type not in valid_qualifier_types:
                            response.error(f"QueryGraph edge '{id}' has a qualifier constraint with qualifier type '{qualifier_type}', which is not a Biolink qualifier", error_code="InvalidQualifier", http_status=422)
                            return response

        return response


    ############################################################################################
    #### Shepherd (D-25 fix): a TRAPI qnode given only by name gets the ids its name resolves to,
    #### as ARAXi's add_qnode(name=...) does (Name Resolver, then the Node Normalizer)
    def resolve_qnode_names(self, message):

        response = self.response
        qnodes = {key: qnode for key, qnode in message['query_graph']['nodes'].items()
                  if isinstance(qnode.get('name'), str) and qnode['name'].strip() and not qnode.get('ids')}
        if not qnodes:
            return response

        names = sorted({qnode['name'] for qnode in qnodes.values()})
        response.debug(f"Looking up ids for names {names} in NodeSynonymizer")
        # the call ARAXi's add_qnode makes: a name is tried as a curie, then through Name Resolver
        synonymizer_results = NodeSynonymizer().get_canonical_curies(curies=names, names=names)
        for key, qnode in qnodes.items():
            name = qnode['name']
            resolved = synonymizer_results.get(name)
            if resolved is None:
                response.error(f"A node with name '{name}' is not in our knowledge graph", error_code="UnresolvableNodeName")
                return response
            qnode['ids'] = [ resolved['preferred_curie'] ]
            response.info(f"Resolved QueryGraph node '{key}' name '{name}' to ids {qnode['ids']}")
        return response


    ############################################################################################
    #### Given an input query with a processing plan, execute that processing plan on the input
    def execute_processing_plan(self,input_operations_dict, mode='ARAX'):

        response = self.response
        response.debug("Entering execute_processing_plan")
        messages = []
        message = None

        # If there is already a message (perhaps with a query_graph) already in the query, preserve it
        if 'message' in input_operations_dict and input_operations_dict['message'] is not None:
            incoming_message = input_operations_dict['message']
            if isinstance(incoming_message,dict):
                incoming_message = Message.from_dict(incoming_message)
            messages = [ incoming_message ]

        #### Pull out the main processing plan
        operations = Operations.from_dict(input_operations_dict["operations"])

        #### Connect to the message store just once, even if we won't use it
        response.debug("Connecting to ResponseCache")
        response_cache = ResponseCache(self.store_response_id)  #  also calls connect

        #### Create a messenger object for basic message processing
        response.debug("Creating ARAXMessenger instance")
        messenger = ARAXMessenger()

        #### If there are URIs provided, try to load them
        force_remote = False
        if operations.message_uris is not None:
            response.debug("Found message_uris")
            for uri in operations.message_uris:
                response.debug(f"    messageURI={uri}")
                matchResult = re.match( re.escape(response_url('')) + r'([^/?#]+)$',uri,re.M|re.I )
                if matchResult and not force_remote:
                    referenced_response_id = matchResult.group(1)
                    response.debug(f"Found local ARAX identifier corresponding to response_id {referenced_response_id}")
                    response.debug(f"Loading response_id {referenced_response_id}")
                    referenced_envelope = response_cache.get_response(referenced_response_id)


                    if isinstance(referenced_envelope,dict):
                        referenced_envelope = Response().from_dict(referenced_envelope)
                        #messages.append(referenced_message)
                        messages = [ referenced_envelope.message ]
                        #eprint(json.dumps(referenced_envelope.message.results,indent=2))
                    else:
                        response.error(f"Unable to load response_id {referenced_response_id}", error_code="CannotLoadPreviousResponseById")
                        return response

                else:
                    loaded_message = messenger.fetch_message(uri)
                    messages = [ loaded_message ]

        #### If there are one or more messages embedded in the POST, process them
        if operations.messages is not None:
            response.debug("Received messages")
            for uploadedMessage in operations.messages:
                response.debug("uploadedMessage is a "+str(uploadedMessage.__class__))
                if str(uploadedMessage.__class__) == "<class 'shepherd_utils.arax.openapi_server.models.message.Message'>":
                    uploadedMessage = ARAXMessenger().from_dict(uploadedMessage)
                    messages.append(uploadedMessage)

                    if uploadedMessage.results:
                        pass
                        #if message["terms"] is None:
                        #    message["terms"] = { "dummyTerm": "giraffe" }
                        #if message["query_type_id"] is None:
                        #    message["query_type_id"] = "UnknownQ"
                        #if message["restated_question"] is None:
                        #    message["restated_question"] = "Unknown question"
                        #if message["original_question"] is None:
                        #    message["original_question"] = "Unknown question"

                        #query = { "query_type_id": message["query_type_id"], "restated_question": message["restated_question"], "original_question": message["original_question"], "terms": message["terms"] }
                    else:
                        #response.error(f"Uploaded message does not contain a results. May be the wrong format")
                        #return response
                        response.warning("There are no results in this uploaded message, but maybe that's okay")
                else:
                    response.error("Uploaded message is not of type Message. It is of type "+str(uploadedMessage.__class__))
                    return response

        #### Take different actions based on the number of messages we now have in hand
        n_messages = len(messages)

        #### If there's no input message, then create one
        if n_messages == 0:
            response.debug("No starting messages were referenced. Will start with a blank template Message")
            messenger.create_envelope(response)

            message = response.envelope.message

        #### If there's on message, we will run with that
        elif n_messages == 1:
            response.debug("A single Message is ready and in hand")
            message = messages[0]
            response.envelope.message = message

        #### Multiple messages unsupported
        else:
            response.warning("Multiple Messages were uploaded or imported by reference. However, proper merging code has not been implemented yet! Will use just the first Message for now.")
            message = messages[0]

        #### TRAPI 2.0 (Shepherd change): a 2.0 message omits the containers it may not send empty
        #### (auxiliary_graphs, knowledge_graph.edges), e.g. a stored response loaded by message_uris;
        #### give the actions the empty ones upstream's messages carry (finalize_trapi2_envelope
        #### drops them again on the way out)
        if n_messages > 0:
            restore_empty_containers(message)

        #### Examine the options that were provided and act accordingly
        optionsDict = {}
        if operations.options:
            response.debug("Processing options were provided, but these are not implemented at the moment and will be ignored")
            for option in operations.options:
                response.debug("   option="+option)
                optionsDict[option] = 1

        # Save the original input query for later reference
        if response.envelope.message.query_graph and response.envelope.message.query_graph.nodes and not hasattr(response, "original_query_graph"):
            response.original_query_graph = copy.deepcopy(response.envelope.message.query_graph)
            edge_or_path_text = ''
            if hasattr(response.original_query_graph,'edges'):
                edge_or_path_text += f" and qedges {str(response.original_query_graph.edges)})"
            if hasattr(response.original_query_graph,'paths'):
                edge_or_path_text += f" and paths {str(response.original_query_graph.paths)})"
            response.debug(f"Saving original query graph (has qnodes {set(response.original_query_graph.nodes)}{edge_or_path_text}")

        #### If there are actions, then fulfill those
        if operations.actions:
            response.debug("Found actions")
            actions_parser = ActionsParser()
            result = actions_parser.parse(operations.actions)
            response.merge(result)
            if result.error_code != 'OK':
                return response

            #### Put our input processing actions into the envelope
            if response.envelope.operations is None:
                response.envelope.operations = {}
            response.envelope.operations['actions'] = operations.actions


            #### Instantiate the individual ARAX processing modules and process DSL commands
            expander = ARAXExpander()
            overlay = ARAXOverlay()
            filter_kg = ARAXFilterKG()
            resultifier = ARAXResultify()
            filter_results = ARAXFilterResults()
            infer = ARAXInfer()
            connect = ARAXConnect()
            self.message = message

            #### Create some empty stubs if they don't exist
            if message.results is None:
                message.results = []


            #### If the mode is asynchronous, then fork here. The parent returns the response thus far that everything checks out and is proceeding
            #### and the child continues to work on the query, eventually to finish and exit()
            if mode == 'asynchronous':
                callback = input_operations_dict['callback']
                if callback.startswith('http://localhost'):
                    response.error(f"ERROR: A callback to localhost ({callback}) does not work. Please specify a resolvable callback URL")
                    return response

                response.info(f"Everything seems in order to begin processing the query asynchronously. Processing will continue and Response will be posted to {callback}")
                newpid = os.fork()
                #### The parent returns to tell the caller that work will proceed
                if newpid > 0:
                    response.envelope.status = 'Running'
                    response.envelope.description = 'Asynchronous answering of query underway'
                    return response
                #### The child continues
                #### The child loses the MySQL connection of the parent, so need to reconnect
                time.sleep(1)
                response_cache.connect()
                time.sleep(1)

                child_pid = os.getpid()
                response.debug(f"Child continues running. Child PID is {child_pid}. Record with alter_tracker_entry()")
                attributes = {
                    'pid': child_pid,
                    'code_description': 'Query executing via /asyncquery (child)'
                }
                query_tracker = ARAXQueryTracker()
                alter_result = query_tracker.alter_tracker_entry(self.response.job_id, attributes)
                response.debug(f"Child PID {child_pid} recorded with result {alter_result}")


            #### If there is already a KG with edges, recompute the qg_keys
            if message.knowledge_graph is not None and len(message.knowledge_graph.edges) > 0:
                resultifier.recompute_qg_keys(response)

            #### Process each action in order
            action_stats = { }
            actions = result.data['actions']
            action = None
            for action in actions:
                # Note: This logging message is keyed off to provide progress updates to the RTX front-end.
                response.info(f"Processing action '{action['command']}' with parameters {action['parameters']}")

                # Catch a crash
                try:
                    if action['command'] == 'create_message' or action['command'] == 'create_envelope':
                        messenger.create_envelope(response)
                        #### Put our input processing actions into the envelope
                        if response.envelope.query_options is None:
                            response.envelope.query_options = {}
                        response.envelope.query_options['actions'] = operations.actions

                    elif action['command'] == 'add_qnode':
                        messenger.add_qnode(response,action['parameters'])

                    elif action['command'] == 'add_qedge':
                        messenger.add_qedge(response,action['parameters'])

                    elif action['command'] == 'add_qpath':
                        messenger.add_qpath(response,action['parameters'])

                    elif action['command'] == 'expand':
                        self.inject_int_value_into_parameters('kp_timeout', response.expand_settings, action['parameters'], 'UserTimeoutNotInt')
                        self.inject_int_value_into_parameters('prune_threshold', response.expand_settings, action['parameters'], 'PruneThresholdNotInt')
                        self.inject_boolean_value_into_parameters('return_minimal_metadata', response.expand_settings, action['parameters'], 'InternalError')
                        if response.status == 'ERROR':
                            if mode == 'asynchronous':
                                self.send_to_callback(callback, response)
                            return response
                        expander.apply(response, action['parameters'], mode=mode)

                    elif action['command'] == 'resultify':
                        resultifier.apply(response, action['parameters'], mode=mode)

                    elif action['command'] == 'scoreless_resultify':
                        resultifier.apply(response, action['parameters'], mode=mode)

                    elif action['command'] == 'overlay':  # recognize the overlay command
                        overlay.apply(response, action['parameters'])

                    elif action['command'] == 'filter_kg':  # recognize the filter_kg command
                        filter_kg.apply(response, action['parameters'])

                    elif action['command'] == 'infer':  # recognize the infer command
                        infer.apply(response, action['parameters'])

                    elif action['command'] == 'filter_results':  # recognize the filter_results command
                        response.debug(f"Before filtering, there are {len(response.envelope.message.results)} results")
                        filter_results.apply(response, action['parameters'])
                        response.debug(f"After filtering, there are {len(response.envelope.message.results)} results")

                    elif action['command'] == 'connect':
                        connect.apply(response, action['parameters'])

                    elif action['command'] == 'return':
                        action_stats['return_action'] = action
                        break

                    elif action['command'] == 'rank_results':
                        response.info("Running experimental reranker on results")
                        try:
                            ranker = ARAXRanker()
                            ranker.aggregate_scores_dmk(response)
                        except Exception as error:
                            exception_type, exception_value, exception_traceback = sys.exc_info()
                            response.error(f"An uncaught error occurred: {error}: {repr(traceback.format_exception(exception_type, exception_value, exception_traceback))}", error_code="UncaughtARAXiError")
                            if mode == 'asynchronous':
                                self.send_to_callback(callback, response)
                            return response

                    else:
                        response.error(f"Unrecognized command {action['command']}", error_code="UnrecognizedCommand")
                        if mode == 'asynchronous':
                            self.send_to_callback(callback, response)
                        return response

                except Exception as error:
                    exception_type, exception_value, exception_traceback = sys.exc_info()
                    response.error(f"An uncaught error occurred: {error}: {repr(traceback.format_exception(exception_type, exception_value, exception_traceback))}", error_code="UncaughtARAXiError")
                    if mode == 'asynchronous':
                        self.send_to_callback(callback, response)
                    return response

                #### If we're in an error state return now
                if response.status != 'OK':
                    response.envelope.status = response.error_code
                    response.envelope.description = response.message
                    if mode == 'asynchronous':
                        self.send_to_callback(callback, response)
                    return response

                #### Immediately after resultify, run the experimental ranker
                if action['command'] == 'resultify' \
                   and 'connect' not in (a['command'] for a in actions):
                    response.info("Running experimental reranker on results")
                    try:
                        ranker = ARAXRanker()
                        ranker.aggregate_scores_dmk(response)
                    except Exception as error:
                        exception_type, exception_value, exception_traceback = sys.exc_info()
                        response.error(f"An uncaught error occurred: {error}: {repr(traceback.format_exception(exception_type, exception_value, exception_traceback))}", error_code="UncaughtARAXiError")
                        if mode == 'asynchronous':
                            self.send_to_callback(callback, response)
                        return response

            result_transformer = ResultTransformer()
            response.debug(f"Calling ResultTransformer; number of results is: {len(response.envelope.message.results)}")
            result_transformer.transform(response)
            response.debug(f"Results have been transformed; number of results is: {len(response.envelope.message.results)}")

            #### At the end, process the explicit return() action, or implicitly perform one
            return_action = { 'command': 'return', 'parameters': { 'response': 'true', 'store': 'true' } }
            if action is not None and action['command'] == 'return':
                return_action = action
                #### If an explicit one left out some parameters, set the defaults
                if 'store' not in return_action['parameters']:
                    return_action['parameters']['store'] = 'false'
                if 'response' not in return_action['parameters']:
                    return_action['parameters']['response'] = 'false'

            #print(json.dumps(ast.literal_eval(repr(response.__dict__)), sort_keys=True, indent=2))
            #for node_key, node in response.envelope.message.knowledge_graph.nodes.items():
            #    if node.attributes is not None:
            #        for attr in node.attributes:
            #            eprint(f"  - {node_key}.{attr.name} is {type(attr.value)}")

            # Fill out the message with data
            response.envelope.status = response.error_code
            response.envelope.description = response.message
            if response.envelope.operations is None:
                response.envelope.operations = operations

            #### Provide the total results count in the Response if it is available
            try:
                response.envelope.total_results_count = response.total_results_count
            except (AttributeError, TypeError):
                pass

            #response.envelope.operations['actions'] = operations.actions

            # Update the resource_id to ARAX if not already present
            for result in response.envelope.message.results:
                if result.resource_id is None:
                    result.resource_id = 'infores:arax'

            # Store the validation and provenance metadata
            #trapi_version = '1.2.0'
            #try:
            #    validate(response.envelope,'Response',trapi_version)
            #    if 'description' not in response.envelope or response.envelope['description'] is None:
            #        response.envelope['description'] = 'reasoner-validator: PASS'
            #    response.envelope['validation_result'] = { 'status': 'PASS', 'version': trapi_version, 'message': '' }

            #except ValidationError as error:
            #    timestamp = str(datetime.now().isoformat())
            #    if 'logs' not in response.envelope or response.envelope['logs'] is None:
            #        response.envelope['logs'] = []
            #    response.envelope['logs'].append( { "code": 'InvalidTRAPI', "level": "ERROR", "message": "TRAPI validator reported an error: " + str(error),
            #                                        "timestamp": timestamp } )
            #    if 'description' not in reponse.envelope or response.envelope['description'] is None:
            #        response.envelope['description'] = ''
            #    response.envelope['description'] = 'ERROR: TRAPI validator reported an error: ' + str(error) + ' --- ' + response.envelope['description']
            #    response.envelope['validation_result'] = { 'status': 'FAIL', 'version': trapi_version, 'message': 'TRAPI validator reported an error: ' + str(error) + ' --- ' + response.envelope['description'] }


            #from ARAX_attribute_parser import ARAXAttributeParser
            #attribute_parser = ARAXAttributeParser(response.envelope,response.envelope['message'])
            #response.envelope.validation_result['provenance_summary'] = attribute_parser.summarize_provenance_info()
            #
            #response.envelope.validation_result = { 'status': 'PASS', 'version': trapi_version, 'size': '?', 'message': '' }
            #

            #### Switch OK to Success for TRAPI compliance
            if response.envelope.status == 'OK':
                response.envelope.status = 'Success'

            if response.envelope.query_options is None:
                response.envelope.query_options = {}
            response.envelope.query_options['query_plan'] = response.query_plan

            # If store=true, then put the message in the database
            response_id = None
            if return_action['parameters']['store'] == 'true':
                response.debug("Storing resulting Message")
                response_id = response_cache.add_new_response(response)
                response.info(f"Result was stored with id {response_id}. It can be viewed at {response_url(response_id)}")
            response.response_id = response_id

            #### Record how many results came back
            message = response.envelope.message
            n_results = len(message.results)
            response.info(f"Processing is complete and resulted in {n_results} results.")
            if response.message == 'Normal completion':
                response.message = f"Normal completion with {n_results} results."

            #### If asking for the full message back
            if return_action['parameters']['response'] == 'true':
                if mode == 'asynchronous':
                    response.info("Processing is complete. Attempting to send the result to the callback URL.")
                    self.send_to_callback(callback, response)
                else:
                    response.info("Processing is complete. Transmitting resulting Message back to client.")
                    return response

            #### Else just the id is returned
            else:
                if response_id is None:
                    response_id = 0
                else:
                    response.info(f"Resulting Message id is {response_id} and is available to fetch via /response endpoint.")

                url = response_url(response_id)

                return( { "status": 200, "response_id": str(response_id), "n_results": n_results, "url": url }, 200)



    ############################################################################################
    def send_to_callback(self, callback, response):
        envelope_dict = response.envelope.to_dict()
        post_succeeded = False
        send_attempts = 0
        timeout = 300

        while send_attempts < 3 and not post_succeeded:
            response.info(f"Attempting to send (with timeout {timeout}) the Response to callback URL: {callback}")
            try:
                post_response_content = requests.post(callback, json=envelope_dict, headers={'accept': 'application/json'}, timeout=timeout)
                status_code = post_response_content.status_code
                if status_code in [ 200, 201 ]:
                    response.info(f"POST to callback URL succeeded with status code {status_code}")
                    post_succeeded = True
                else:
                    response.warning(f"POST to callback URL failed with status code {status_code}")

            except Exception as error:
                if 'Read timed out' in f"{error}":
                    response.warning(f"Attempt to send Response to callback URL {callback} timed out after {timeout} seconds. We will assume that it was received but just not acknowledged")
                    post_succeeded = True
                else:
                    response.warning(f"Unable to make a connection to callback URL {callback} with error {error}")

            send_attempts += 1
            if not post_succeeded:
                response.info("Wait 10 seconds before trying again")
                time.sleep(10)

        if not post_succeeded:
            response.error(f"Did not received a positive acknowledgement from sending the Response to callback URL {callback} after {send_attempts} tries. Work may be lost", error_code="UnreachableCallback")

        self.track_query_finish()
        os._exit(0)


    ############################################################################################
    def inject_int_value_into_parameters(self, parameter_name, additional_properties, parameters, error_code):
        parameter_value = None
        if additional_properties is not None and parameter_name in additional_properties and additional_properties[parameter_name] is not None:
            parameter_value = additional_properties[parameter_name]
            #### Try to convery the value to an integer
            try:
                parameter_value = int(parameter_value)
            except (ValueError, TypeError):
                self.response.error(f"Unable to convert parameter {parameter_name} = '{parameter_value}' into an integer", error_code=error_code)
                return
        #### Only update the value in parameters if one was not explicitly specified
        if parameter_name not in parameters and parameter_value is not None:
            parameters[parameter_name] = parameter_value


    ############################################################################################
    def inject_boolean_value_into_parameters(self, parameter_name, additional_properties, parameters, error_code):
        parameter_value = False
        if additional_properties is not None and parameter_name in additional_properties and additional_properties[parameter_name] is not None:
            if additional_properties[parameter_name] is True:
                parameter_value = True
        parameters[parameter_name] = parameter_value


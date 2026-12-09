"""TRAPI message merging, ported from NCATSTranslator/Relay @ 4d38cd2
tr_sys/tr_ars/utils.py (mergeMessages, mergeMessagesRecursive, getResultMap,
mergeDicts, is_missing, get_msg_stats) and bindings.py. Upstream dropped its
TranslatorMessage wrapper with its move to TRAPI 2.0 (Relay PR #922) and
merges the raw message dicts; the port keeps the wrapper as its container,
with the same results.

Control flow, special-cased keys and the swallow-and-continue exception
handling follow upstream, and the golden parity suite
(tests/unit/ars/test_golden_parity.py) pins the outputs. These upstream bugs
are deliberately NOT reproduced (see docs/ARS_PARITY_REGISTER.md):

  - ``TranslatorMessage.to_dict`` emitted ``"results": {}`` for a message
    with no results, which is not valid TRAPI;
  - the ``attributes`` branch deduped a merged value list with ``set()``,
    which raises on a list of objects and silently dropped the current
    agent's values for that attribute (see ``_union_values``);
  - the list-of-hashables branch appended ``set(current) - set(merged)``,
    whose order depends on the process's hash seed; the same values are
    appended in the current list's order, so a merge is reproducible;
  - the list-of-objects branch keyed entries on ``resource_id`` /
    ``qualifier_type_id`` and dropped every object carrying neither, from
    both sides, so such a list merged to ``[]``.

TRAPI 2.0 (both Shepherd and, since Relay PR #922, upstream speak 2.0; the
goldens are Relay's output over the 2.0 corpus -- see the register). Where
the port still differs:

  - the ``node_bindings`` branch unions ``ids`` in a stable order (upstream
    folds the two binding objects with mergeDicts, whose list branch
    appends a set difference);
  - a conflict on a single-valued TRAPI member (``knowledge_level``,
    ``agent_type``, ``predicate``, ``qualifier_value`` ...) keeps the first
    value (a provided knowledge level / agent type beats ``not_provided``)
    instead of becoming ``[merged, current]`` (``_resolve_scalar_conflict``);
  - ``to_dict`` omits an absent query graph / knowledge graph / auxiliary
    graphs rather than emitting ``{}``, and a message without a knowledge
    graph merges instead of raising KeyError.

Any further change here needs the goldens re-recorded and the divergence
written down.
"""

import copy
import json
import logging
import typing

import orjson

from shepherd_utils.trapi import binding_ids

from .bindings import result_key

logger = logging.getLogger(__name__)


class QueryGraph:
    def __init__(self, qg):
        # upstream returned early on None, leaving every attribute unset so
        # the next getter raised AttributeError instead of reading empty
        self.__rawGraph = qg if qg is not None else {}
        qg = self.__rawGraph
        self.__nodes = qg.get("nodes", {})
        self.__edges = qg.get("edges", [])
        self.__paths = qg.get("paths", [])

    def getEdges(self):
        return self.__edges

    def getNodes(self):
        return self.__nodes

    def getPaths(self):
        return self.__paths

    def getRawGraph(self):
        return self.__rawGraph

    def __json__(self):
        return json.dumps(self.getRawGraph())


class KnowledgeGraph:
    def __init__(self, kg):
        # as QueryGraph: empty rather than unset
        self.rawGraph = kg if kg is not None else {"nodes": {}, "edges": {}}
        kg = self.rawGraph
        self.__nodes = kg.get("nodes", {})
        self.__edges = kg.get("edges", {})

    def getEdges(self):
        return self.__edges

    def getNodes(self):
        return self.__nodes

    def getAllIds(self):
        nodes = self.getNodes()
        ids = []
        for node in nodes:
            ids.append(node)
        return ids

    def getNodeById(self, id):
        nodes = self.getNodes()
        node = nodes.get(id)
        return node

    def getRaw(self):
        return self.rawGraph

    def getEdgeById(self, id):
        edges = self.getEdges()
        edge = edges.get(id)
        return edge

    def __json__(self):
        return json.dumps(self.getRaw())


class Results:
    def __init__(self, results):
        # as QueryGraph: empty rather than unset
        self.__results = results if results is not None else []

    def getNodeBindings(self):
        nodeBindings = []
        for result in self.__results:
            nodeBindings.append(result["node_bindings"])
        return nodeBindings

    def getRaw(self):
        return self.__results


class TranslatorMessage:
    def __init__(self, message):
        if "results" in message:
            self.__results = Results(message["results"])
        else:
            self.__results = None

        if "knowledge_graph" in message:
            self.__kg = KnowledgeGraph(message["knowledge_graph"])
        else:
            self.__kg = None

        if "query_graph" in message:
            self.__qg = QueryGraph(message["query_graph"])
        else:
            self.__qg = None

        if "auxiliary_graphs" in message:
            self.__ag = message["auxiliary_graphs"]
        else:
            self.__ag = None
        self.__sharedResults = None

    def getResults(self):
        return self.__results

    def getQueryGraph(self):
        return self.__qg

    def getKnowledgeGraph(self):
        return self.__kg

    def getAuxiliaryGraphs(self):
        return self.__ag

    def getResultMap(self):
        """The results keyed by ``result_key``, or None without results."""
        results = self.getResults()
        if results is None:
            return None
        return getResultMap(results.getRaw())

    def setQueryGraph(self, qg):
        self.__qg = qg

    def setKnowledgeGraph(self, kg):
        self.__kg = kg

    def setResults(self, results):
        self.__results = results

    def setAuxGraphs(self, aux_graphs):
        self.__ag = aux_graphs

    def to_dict(self):
        """The message as a TRAPI 2.0 ``{"message": ...}`` dict.

        Upstream filled every absent component with ``{}`` (and ``results``
        too, which is an array). In TRAPI 2.0 an empty query graph or
        knowledge graph is invalid (``nodes`` is required) and
        ``auxiliary_graphs`` has minProperties 1, so an absent or empty
        component is omitted instead; ``results`` is ``[]`` when there are
        none, as 2.0 asks of a response.
        """
        d = {}
        qg = self.getQueryGraph()
        if qg is not None and qg.getRawGraph():
            d["query_graph"] = qg.getRawGraph()
        kg = self.getKnowledgeGraph()
        if kg is not None and kg.getRaw():
            kg.getRaw().setdefault("nodes", {})
            d["knowledge_graph"] = kg.getRaw()
        if self.getResults() is not None:
            d["results"] = self.getResults().getRaw()
        else:
            d["results"] = []
        if self.getAuxiliaryGraphs():
            d["auxiliary_graphs"] = self.getAuxiliaryGraphs()
        return {"message": d}


def mergeMessages(messageList, pk, copy_inputs=True):
    """Merge ``messageList`` into one TranslatorMessage.

    ``copy_inputs`` False skips upstream's deep copy of every input and
    merges them in place (the result shares, and the inputs are left
    holding, mutated structure). For a caller whose inputs are throwaway --
    the ARS fold, which decodes both messages fresh from the store just for
    this -- the copy is pure overhead: deep-copying two multi-MB messages
    costs more than decoding them did. The merged output is the same.
    """
    messageListCopy = copy.deepcopy(messageList) if copy_inputs else list(messageList)
    message = messageListCopy.pop()
    merged = mergeMessagesRecursive(message, messageListCopy, pk)
    return merged


def getResultMap(results):
    """Results keyed by ``result_key`` (Relay PR #922). Two results of one
    message with the same key are combined with mergeDicts; a result with
    no key gets one of its own, so it is never combined with anything."""
    result_map = {}
    for result in results or ():
        key = result_key(result)
        if key is None:
            # Incomplete bindings do not supply enough evidence to combine results.
            result_map[object()] = result
        elif key in result_map:
            result_map[key] = mergeDicts(result, result_map[key])
        else:
            result_map[key] = result
    return result_map


def mergeMessagesRecursive(mergedMessage, messageList, pk):
    # Upstream averaged list-valued normalized_scores here until Relay PR
    # #922; nothing has produced them since score normalization stopped
    # running (Relay PR #898).
    if len(messageList) == 0:
        return mergedMessage
    else:
        currentMessage = messageList.pop()
        # knowledge_graph and results are optional in TRAPI 2.0; upstream
        # dereferenced both unconditionally (AttributeError / TypeError)
        ckg = _raw_kg(currentMessage)
        mkg = _raw_kg(mergedMessage)
        mergedKnowledgeGraph = mergeDicts(ckg, mkg)

        currentResultMap = currentMessage.getResultMap()
        mergedResultMap = mergedMessage.getResultMap()
        if mergedResultMap is None:
            mergedResultMap = {}
        mergeDicts(currentResultMap, mergedResultMap)

        currentAux = currentMessage.getAuxiliaryGraphs()
        mergedAux = mergedMessage.getAuxiliaryGraphs()
        mergedAux = mergeDicts(currentAux, mergedAux)

        values = mergedResultMap.values()
        newResults = Results(list(values))
        mergedMessage.setResults(newResults)
        mergedMessage.setKnowledgeGraph(KnowledgeGraph(mergedKnowledgeGraph))
        mergedMessage.setAuxGraphs(mergedAux)

        return mergeMessagesRecursive(mergedMessage, messageList, pk)


def _raw_kg(message):
    kg = message.getKnowledgeGraph()
    return kg.getRaw() if kg is not None else None


def _object_key(item):
    """What mergeDicts matches two objects in a list on, or None."""
    for field in ("resource_id", "qualifier_type_id"):
        if field in item:
            return (field, item[field])
    return None


def _value_key(value):
    """A stable identity for one attribute value, hashable or not.

    Scalars are keyed by (type, value) so 1, True and "1" stay distinct;
    anything else is keyed by its sorted-key serialization, which gives
    dicts and lists an identity a set can hold.
    """
    if value is None or isinstance(value, (str, int, float, bool)):
        return (type(value).__name__, value)
    try:
        # orjson is several times faster than json.dumps here, and two values
        # serialize equal under it exactly when they do under json for
        # anything a decoded message holds (NaN, which orjson writes as null,
        # never comes out of orjson.loads)
        return ("json", orjson.dumps(value, option=orjson.OPT_SORT_KEYS))
    except Exception:
        pass
    try:
        return ("pyjson", json.dumps(value, sort_keys=True, default=repr))
    except Exception:
        return ("repr", repr(value))


#: The JSON scalar types, all hashable. Checked by exact type before falling
#: back to ``isinstance(x, typing.Hashable)``, which goes through typing's
#: ABC machinery and was a fifth of the whole merge's time.
_HASHABLE_SCALARS = frozenset({str, int, float, bool, type(None)})


def _hashable(value):
    """``isinstance(value, typing.Hashable)``, fast for JSON scalars."""
    return type(value) in _HASHABLE_SCALARS or isinstance(value, typing.Hashable)


#: Below this many (merged x incoming) attribute pairs the attributes branch
#: just scans; above it, it indexes the merged list by type id first.
_ATTRIBUTE_INDEX_MIN_WORK = 64


def _attribute_type_index(attributes):
    """``{attribute_type_id: [attributes]}`` over the attributes that carry
    a hashable type id, in list order; the attributes branch's lookups go
    through it instead of rescanning the merged list for every incoming
    attribute."""
    index = {}
    for attribute in attributes:
        _index_attribute(index, attribute)
    return index


def _index_attribute(index, attribute):
    if "attribute_type_id" in attribute.keys():
        type_id = attribute["attribute_type_id"]
        if _hashable(type_id):
            index.setdefault(type_id, []).append(attribute)


def _as_value_list(value):
    if isinstance(value, list):
        return value
    return [] if value is None else [value]


def _union_values(merged_value, current_value):
    """Union two attribute value lists, preserving order and dropping repeats.

    Upstream did ``list(set(merged + current))``. A value list of OBJECTS --
    publications carrying metadata, for instance -- raised
    ``TypeError: unhashable type: 'dict'``; the generic except swallowed it,
    the ``break`` never ran, and because this is the else-branch of "append
    the whole attribute", the current agent's values were dropped from the
    merged message entirely. Serializing unhashable members gives them an
    identity to dedupe on, and keeping insertion order makes the result
    independent of the hash seed (upstream's set union was not).
    """
    out = []
    seen = set()
    for value in _as_value_list(merged_value) + _as_value_list(current_value):
        key = _value_key(value)
        if key in seen:
            continue
        seen.add(key)
        out.append(value)
    return out


#: TRAPI 2.0 members whose schema type is a single string / boolean / enum,
#: which is to say every scalar member of Edge, Node (``name`` is handled on
#: its own, as upstream did), RetrievalSource, Qualifier and Attribute, plus
#: Analysis's. Upstream turned ANY conflicting scalar into ``[merged,
#: current]``; for these that produces an invalid document (a list where a
#: string is required), so a conflict keeps one value instead -- see
#: ``_resolve_scalar_conflict``. Free-form members (``Attribute.value``) and
#: extra properties the ARS or an ARA hangs on a result keep upstream's
#: list-of-both behaviour.
_SINGLE_VALUED_MEMBERS = frozenset(
    {
        # Edge
        "subject",
        "object",
        "predicate",
        "knowledge_level",
        "agent_type",
        # Node
        "is_set",
        # RetrievalSource
        "resource_id",
        "resource_role",
        # Qualifier
        "qualifier_type_id",
        "qualifier_value",
        # Attribute
        "attribute_type_id",
        "value_type_id",
        "original_attribute_name",
        "value_url",
        "attribute_source",
        "description",
        # Analysis
        "scoring_method",
    }
)

#: The biolink value that says a knowledge_level / agent_type is unknown.
NOT_PROVIDED = "not_provided"


def _resolve_scalar_conflict(key, merged_value, current_value):
    """Pick the one value a conflicting single-valued member keeps.

    The value that got there first wins: ``current_value`` (``dcurrent``).
    In the ARS fold ``merge_received`` folds the accumulated merged version
    (``dcurrent``) INTO the newly arriving ARA's message (``dmerged``), so
    that is the value every earlier merged version already served -- a
    later ARA cannot flip an edge's knowledge level under a client that has
    read it. (For ``mergeMessages([a, b])`` generally: ``a``'s value.)

    ``knowledge_level`` / ``agent_type`` add one precedence: a provided
    value beats biolink's ``not_provided`` (the value TOM's 1.x -> 2.0
    conversion fills in when an ARA said nothing), so the merge never loses
    information to a default. There is no biolink ordering between two
    provided knowledge levels that would make a better tie-break than
    arrival order.
    """
    if key in ("knowledge_level", "agent_type"):
        if current_value == NOT_PROVIDED and merged_value != NOT_PROVIDED:
            return merged_value
    return current_value


def is_missing(value):
    """None, or a string that says nothing: blank, "none" or "null" in any
    case (Relay PR #918)."""
    return value is None or (
        isinstance(value, str) and value.strip().casefold() in {"", "none", "null"}
    )


def mergeDicts(dcurrent, dmerged):
    if dcurrent is None:
        dcurrent = {}
    if dmerged is None:
        dmerged = {}
    for key in dcurrent.keys():
        cv = dcurrent[key]
        if key in dmerged.keys():
            mv = dmerged[key]
            # Relay PR #918: a merged value that says nothing (None, "",
            # "none", "null") is filled in from the current side; a current
            # value that says nothing leaves the merged one alone.
            if isinstance(mv, str) and isinstance(cv, str) and mv == cv:
                continue
            if is_missing(mv):
                if not is_missing(cv):
                    dmerged[key] = cv
                continue
            if key == "node_bindings":
                # Union the two results' bindings per query-graph node, as
                # upstream has since Relay PR #922 (before it, a for/else
                # bug dropped current-only bindings). One {"ids": [...]}
                # object per query node, so the union is of ids
                # (order-stable, merged side first); any other member a
                # binding carries is folded with mergeDicts.
                for node_key, current_binding in cv.items():
                    merged_binding = mv.get(node_key)
                    if not isinstance(merged_binding, dict):
                        mv[node_key] = current_binding
                        continue
                    if not isinstance(current_binding, dict):
                        continue
                    ids = list(
                        dict.fromkeys(
                            binding_ids(merged_binding) + binding_ids(current_binding)
                        )
                    )
                    rest = {k: v for k, v in current_binding.items() if k != "ids"}
                    if rest:
                        mergeDicts(rest, merged_binding)
                    merged_binding["ids"] = ids
                dmerged[key] = mv

            # attributes are another special case. We largely want to append,
            # but combine values of matching attributes whose value are lists.
            elif key == "attributes":
                # Merged attributes by type id, kept up to date as current
                # ones are appended (a later current attribute of the same
                # type then sees them, as the scan did). Only worth building
                # when the scans it saves add up: most nodes and edges carry
                # a handful of attributes, and scanning those is cheaper.
                type_index = (
                    _attribute_type_index(mv)
                    if len(mv) * len(cv) >= _ATTRIBUTE_INDEX_MIN_WORK
                    else None
                )
                for current_attribute in cv:
                    if (
                        "attribute_type_id" in current_attribute.keys()
                        and "value" in current_attribute.keys()
                    ):
                        current_type_id = current_attribute["attribute_type_id"]
                        indexed = (
                            type_index is not None
                            and current_type_id is not None
                            and _hashable(current_type_id)
                        )
                        if indexed:
                            occurence_count = min(
                                len(type_index.get(current_type_id, ())), 2
                            )
                        else:
                            # short lists, and None / unhashable type ids
                            occurence_count = 0
                            for merged_attribute in mv:
                                if (
                                    "attribute_type_id" in merged_attribute.keys()
                                    and merged_attribute["attribute_type_id"]
                                    == current_type_id
                                ):
                                    occurence_count += 1
                                    if occurence_count > 1:
                                        break

                        if (
                            occurence_count > 1
                            or occurence_count == 0
                            or not isinstance(current_attribute["value"], list)
                        ):
                            mv.append(current_attribute)
                            if type_index is not None:
                                _index_attribute(type_index, current_attribute)
                        else:
                            folded = False
                            try:
                                if indexed:
                                    # exactly one merged attribute has it
                                    candidates = type_index[current_type_id]
                                else:
                                    candidates = mv
                                for merged_attribute in candidates:
                                    if (
                                        merged_attribute.get("attribute_type_id")
                                        == current_type_id
                                    ):
                                        merged_attribute["value"] = _union_values(
                                            merged_attribute.get("value"),
                                            current_attribute["value"],
                                        )
                                        folded = True
                                        break
                            except Exception as e:
                                logger.error(f"attribute merge failure: {e}")
                            if not folded:
                                # never silently drop a contribution: if the
                                # fold did not happen, keep the attribute
                                mv.append(current_attribute)
                                if type_index is not None:
                                    _index_attribute(type_index, current_attribute)

                # upstream returned here until Relay PR #922, abandoning
                # every key it had not reached yet
                continue
            # analyses are a special case: append at the result level
            elif key == "analyses":
                if cv is not None:
                    dmerged[key] = mv + cv
                continue
            elif isinstance(cv, dict) and isinstance(mv, dict):
                dmerged[key] = mergeDicts(cv, mv)
            elif isinstance(mv, list) and not isinstance(cv, list):
                mv.append(cv)
            elif isinstance(mv, list) and isinstance(cv, list):
                try:
                    if all(isinstance(x, dict) for x in mv) and all(
                        isinstance(y, dict) for y in cv
                    ):
                        # Objects are matched on resource_id / qualifier_type_id.
                        # Upstream dropped every object carrying NEITHER field --
                        # from both sides, since it replaced the merged list with
                        # the keyed map's values -- so a list of objects of any
                        # other shape merged to []. They are carried through here
                        # instead, deduped, after the keyed ones.
                        mmap = {}
                        unkeyed = []
                        for md in mv:
                            mkey = _object_key(md)
                            if mkey is None:
                                unkeyed.append(md)
                            else:
                                mmap[mkey] = md
                        for cd in cv:
                            ckey = _object_key(cd)
                            if ckey is None:
                                unkeyed.append(cd)
                            elif ckey in mmap:
                                mmap[ckey] = mergeDicts(cd, mmap[ckey])
                            else:
                                mmap[ckey] = cd
                        dmerged[key] = list(mmap.values()) + _union_values(
                            None, unkeyed
                        )

                    elif all(_hashable(x) for x in mv) and all(
                        _hashable(y) for y in cv
                    ):
                        # upstream's ``mv + list(set(cv) - set(mv))``, in
                        # cv's order rather than the hash seed's
                        present = set(mv)
                        dmerged[key] = mv + [
                            y for y in dict.fromkeys(cv) if y not in present
                        ]
                    else:
                        dmerged[key] = mv + cv

                except Exception as e:
                    logger.debug(f"list merge fallback: {e}")
            else:
                try:
                    if is_missing(cv):
                        continue
                    if _hashable(mv) and _hashable(cv) and mv == cv:
                        continue
                    else:
                        if key == "score":
                            del dmerged[key]
                            dmerged["scores"] = [mv, cv]
                        elif key == "name":
                            # kg node names can't be a list
                            continue
                        elif key in _SINGLE_VALUED_MEMBERS:
                            # a TRAPI-typed scalar can't be a list either
                            dmerged[key] = _resolve_scalar_conflict(key, mv, cv)
                        else:
                            dmerged[key] = [mv, cv]
                except Exception as e:
                    logger.debug(f"scalar merge fallback: {e}")
        else:
            dmerged[key] = cv
    return dmerged


#: Components every stats block reports, 0 when absent. Upstream's to_dict
#: always emitted all four (as ``{}`` when empty); the 2.0 to_dict omits an
#: absent one, and the stats shape subscribers see must not change with it.
_STATS_COMPONENTS = ("query_graph", "knowledge_graph", "results", "auxiliary_graphs")


def get_msg_stats(mesg_dict):
    """Component counts for the parent's params.stats (upstream's shape).

    Tolerates absent / null components, which TRAPI 2.0 allows."""
    message = mesg_dict.get("message") or {}
    stats = {}
    for component in dict.fromkeys((*_STATS_COMPONENTS, *message.keys())):
        value = message.get(component) or {}
        if component == "knowledge_graph":
            for subComp in ["nodes", "edges"]:
                stats[f"{component}_{subComp}"] = len(value.get(subComp) or {})
        else:
            stats[component] = len(value)
    return stats

//! A straight port of merge_message's merge pass (workers/merge_message/worker.py)
//! and the helpers it calls from shepherd_utils (merge_kgraph,
//! filter_kgraph_orphans, prepare_stored_response), on serde_json::Value with
//! insertion order preserved, so the output matches Python's dict order.
//!
//! Python behaviour that this keeps, on purpose:
//! - truthiness (`if not v`) as Python's: null, false, 0, "", [], {} are false;
//! - dict equality ignores key order (IndexMap's PartialEq does too);
//! - `combine_unique_dicts` de-duplicates on a sorted-keys serialisation;
//! - `list(set(a) | set(b))` (node categories, aux-graph edges) has no defined
//!   order in Python; here it is a then b's new items. compare.py compares
//!   those lists as sets.
//! - uuid4 ids for new aux graphs and inferred edges (compare.py renames them).

use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::{json, Map, Value};
use std::borrow::Cow;
use std::io::Write;

pub type Obj = Map<String, Value>;

pub(crate) const SUPPORT_GRAPHS: &str = "biolink:support_graphs";

#[derive(Debug)]
pub struct MergeError(pub String);

impl std::fmt::Display for MergeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

pub(crate) fn err<T>(msg: impl Into<String>) -> Result<T, MergeError> {
    Err(MergeError(msg.into()))
}

pub fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().map(|f| f != 0.0).unwrap_or(true),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

/// `x.get(k)` on a value that may not be an object.
pub(crate) fn get<'a>(v: &'a Value, k: &str) -> Option<&'a Value> {
    v.as_object().and_then(|o| o.get(k))
}

/// `x.get(k) or default` as an array slice.
pub(crate) fn arr<'a>(v: Option<&'a Value>) -> &'a [Value] {
    match v {
        Some(Value::Array(a)) => a,
        _ => &[],
    }
}

pub(crate) fn obj_or_empty(v: Option<&Value>) -> Option<&Obj> {
    v.and_then(|v| v.as_object())
}

/// `binding_ids(binding)`: the ids of a binding, tolerating an absent one.
pub(crate) fn binding_ids(binding: Option<&Value>) -> &[Value] {
    match binding {
        Some(Value::Object(o)) => arr(o.get("ids")),
        _ => &[],
    }
}

pub(crate) fn node_binding_ids<'a>(result: &'a Value, qnode: &str) -> &'a [Value] {
    binding_ids(get(result, "node_bindings").and_then(|nb| get(nb, qnode)))
}

pub(crate) fn edge_binding_ids(analysis: &Value) -> Vec<Value> {
    let mut ids = Vec::new();
    if let Some(Value::Object(eb)) = get(analysis, "edge_bindings") {
        for b in eb.values() {
            ids.extend_from_slice(binding_ids(Some(b)));
        }
    }
    ids
}

pub(crate) fn make_binding<'a>(ids: impl IntoIterator<Item = &'a Value>) -> Value {
    let mut seen: FxHashSet<&Value> = FxHashSet::default();
    let mut out = Vec::new();
    for id in ids {
        if seen.insert(id) {
            out.push(id.clone());
        }
    }
    json!({ "ids": out })
}

pub(crate) fn add_binding_ids(bindings: &mut Obj, key: &str, ids: &[Value]) {
    match bindings.get_mut(key) {
        None => {
            bindings.insert(key.to_string(), make_binding(ids));
        }
        Some(existing) => {
            let mut all: Vec<Value> = binding_ids(Some(existing)).to_vec();
            all.extend_from_slice(ids);
            *existing = make_binding(all.iter());
        }
    }
}

pub(crate) fn edge_support_graphs(edge: &Value) -> Vec<&Value> {
    let mut out = Vec::new();
    for a in arr(get(edge, "attributes")) {
        if get(a, "attribute_type_id").and_then(|v| v.as_str()) == Some(SUPPORT_GRAPHS) {
            out.extend(arr(get(a, "value")).iter());
        }
    }
    out
}

pub(crate) fn is_support_edge(edge: &Value) -> bool {
    !edge_support_graphs(edge).is_empty()
}

/// Serialise with object keys sorted: the signature `json.dumps(...,
/// sort_keys=True)` / `orjson.dumps(..., OPT_SORT_KEYS)` gives.
pub fn write_sorted(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::Object(o) => {
            let mut keys: Vec<&String> = o.keys().collect();
            keys.sort_unstable();
            out.push(b'{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                serde_json::to_writer(&mut *out, k).unwrap();
                out.push(b':');
                write_sorted(&o[k], out);
            }
            out.push(b'}');
        }
        Value::Array(a) => {
            out.push(b'[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_sorted(x, out);
            }
            out.push(b']');
        }
        _ => serde_json::to_writer(&mut *out, v).unwrap(),
    }
}

pub(crate) fn signature(v: &Value, buf: &mut Vec<u8>) -> Vec<u8> {
    buf.clear();
    write_sorted(v, buf);
    buf.clone()
}

/// `combine_unique_dicts`: list1 then list2, without repeats.
pub(crate) fn combine_unique(list1: Vec<Value>, list2: Vec<Value>) -> Vec<Value> {
    let mut seen: FxHashSet<Vec<u8>> = FxHashSet::default();
    let mut buf = Vec::with_capacity(256);
    let mut out = Vec::with_capacity(list1.len() + list2.len());
    for d in list1.into_iter().chain(list2) {
        if seen.insert(signature(&d, &mut buf)) {
            out.push(d);
        }
    }
    out
}

pub(crate) fn take_list(v: Option<&mut Value>) -> Vec<Value> {
    match v {
        Some(Value::Array(a)) => std::mem::take(a),
        _ => Vec::new(),
    }
}

/// `merge_kgraph(og, new, source)`: fold `new` into `og` in place.
pub fn merge_kgraph(og: &mut Obj, mut new: Obj, aggregator: &Value) -> Result<(), MergeError> {
    let Some(Value::Object(new_nodes)) = new.remove("nodes") else {
        return err("KeyError: 'nodes'");
    };
    let Some(Value::Object(new_edges)) = new.remove("edges") else {
        return err("KeyError: 'edges'");
    };
    {
        let og_nodes = og
            .entry("nodes")
            .or_insert_with(|| Value::Object(Obj::new()))
            .as_object_mut()
            .unwrap();
        for (key, mut value) in new_nodes {
            let Some(existing) = og_nodes.get_mut(&key) else {
                og_nodes.insert(key, value);
                continue;
            };
            let (Some(ex), Some(nv)) = (existing.as_object_mut(), value.as_object_mut()) else {
                continue;
            };
            if let Some(name) = nv.get("name") {
                if truthy(name) {
                    ex.insert("name".into(), name.clone());
                }
            }
            if let Some(new_cats) = nv.remove("categories") {
                if truthy(&new_cats) {
                    match ex.get_mut("categories") {
                        Some(Value::Array(cats)) if !cats.is_empty() => {
                            // list(set(a) | set(b)), in a-then-b order
                            let mut seen: FxHashSet<Value> = FxHashSet::default();
                            let all: Vec<Value> = cats.drain(..).chain(arr(Some(&new_cats)).iter().cloned()).collect();
                            *cats = all.into_iter().filter(|c| seen.insert(c.clone())).collect();
                        }
                        _ => {
                            ex.insert("categories".into(), new_cats);
                        }
                    }
                }
            }
            if let Some(new_attrs) = nv.get_mut("attributes") {
                if truthy(new_attrs) {
                    let new_attrs = take_list(Some(new_attrs));
                    let ex_attrs = ex.get_mut("attributes");
                    if ex_attrs.as_deref().map(truthy).unwrap_or(false) {
                        let old = take_list(ex_attrs);
                        ex.insert("attributes".into(), Value::Array(combine_unique(old, new_attrs)));
                    } else {
                        ex.insert("attributes".into(), Value::Array(new_attrs));
                    }
                }
            }
        }
    }
    let og_edges = og
        .entry("edges")
        .or_insert_with(|| Value::Object(Obj::new()))
        .as_object_mut()
        .unwrap();
    for (key, mut value) in new_edges {
        let Some(existing) = og_edges.get_mut(&key) else {
            let support = is_support_edge(&value);
            if let Some(Value::Array(sources)) = value.get_mut("sources") {
                if !sources.is_empty() && !support && !sources.contains(aggregator) {
                    sources.push(aggregator.clone());
                }
            }
            og_edges.insert(key, value);
            continue;
        };
        let (Some(ex), Some(nv)) = (existing.as_object_mut(), value.as_object_mut()) else {
            continue;
        };
        for field in ["attributes", "sources"] {
            if let Some(new_list) = nv.get_mut(field) {
                if truthy(new_list) {
                    let new_list = take_list(Some(new_list));
                    let ex_list = ex.get_mut(field);
                    if ex_list.as_deref().map(truthy).unwrap_or(false) {
                        let old = take_list(ex_list);
                        ex.insert(field.into(), Value::Array(combine_unique(old, new_list)));
                    } else {
                        ex.insert(field.into(), Value::Array(new_list));
                    }
                }
            }
        }
    }
    Ok(())
}

/// `_merge_aux_graphs`
pub(crate) fn merge_aux_graphs(merged: &mut Obj, src: Option<Value>, warnings: &mut usize) {
    let Some(Value::Object(src)) = src else { return };
    for (aux_id, aux) in src {
        let Some(existing) = merged.get_mut(&aux_id) else {
            merged.insert(aux_id, aux);
            continue;
        };
        let (Some(ex), Value::Object(aux)) = (existing.as_object_mut(), aux) else {
            continue;
        };
        for (key, val) in aux {
            match ex.get_mut(&key) {
                Some(Value::Array(list)) => {
                    // list(set(existing + val))
                    let mut seen: FxHashSet<Value> = FxHashSet::default();
                    let all: Vec<Value> = list.drain(..).chain(arr(Some(&val)).iter().cloned()).collect();
                    *list = all.into_iter().filter(|x| seen.insert(x.clone())).collect();
                }
                Some(_) => *warnings += 1,
                None => {
                    ex.insert(key, val);
                }
            }
        }
    }
}

// --- filters on each callback --------------------------------------------

pub(crate) fn has_unique_nodes(result: &Value) -> Result<bool, MergeError> {
    let Some(Value::Object(nb)) = get(result, "node_bindings") else {
        return err("KeyError: 'node_bindings'");
    };
    let mut seen: FxHashSet<Vec<&Value>> = FxHashSet::default();
    for b in nb.values() {
        let mut ids: Vec<&Value> = binding_ids(Some(b)).iter().collect();
        ids.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
        ids.dedup();
        if !seen.insert(ids) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn message_mut(response: &mut Value) -> &mut Obj {
    response.as_object_mut().unwrap().get_mut("message").unwrap().as_object_mut().unwrap()
}

/// `filter_repeated_nodes` on a result list; true when it dropped any.
pub(crate) fn drop_repeated_node_results(results: &mut Vec<Value>) -> Result<bool, MergeError> {
    let n = results.len();
    if n == 0 {
        return Ok(false);
    }
    let mut keep = Vec::with_capacity(n);
    for r in results.drain(..) {
        if has_unique_nodes(&r)? {
            keep.push(r);
        }
    }
    let changed = keep.len() != n;
    *results = keep;
    Ok(changed)
}

pub(crate) fn filter_repeated_nodes(response: &mut Value) -> Result<(), MergeError> {
    let message = message_mut(response);
    let Some(Value::Array(results)) = message.get_mut("results") else {
        return Ok(());
    };
    if drop_repeated_node_results(results)? {
        filter_kgraph_orphans(message);
    }
    Ok(())
}

pub(crate) fn get_promiscuous_qnodes(qg: &Value) -> Vec<String> {
    let Some(Value::Object(edges)) = get(qg, "edges") else { return vec![] };
    if edges.len() < 3 {
        return vec![];
    }
    let mut subjects: indexmap_lite::OrderedMap<Vec<&str>> = Default::default();
    let mut objects: indexmap_lite::OrderedMap<Vec<&str>> = Default::default();
    for (id, e) in edges {
        let s = get(e, "subject").and_then(|v| v.as_str()).unwrap_or("");
        let o = get(e, "object").and_then(|v| v.as_str()).unwrap_or("");
        subjects.entry(s).push(id.as_str());
        objects.entry(o).push(id.as_str());
    }
    let mut center = Vec::new();
    for nodelist in [&subjects, &objects] {
        for (node, ids) in nodelist.iter() {
            if ids.len() < 2 {
                continue;
            }
            for i in 0..ids.len() {
                for j in i + 1..ids.len() {
                    let (e1, e2) = (&edges[ids[i]], &edges[ids[j]]);
                    if get(e1, "predicates") == get(e2, "predicates") {
                        let q1 = get(e1, "constraints").filter(|c| truthy(c)).and_then(|c| get(c, "qualifiers"));
                        let q2 = get(e2, "constraints").filter(|c| truthy(c)).and_then(|c| get(c, "qualifiers"));
                        if q1 == q2 {
                            center.push(node.to_string());
                        }
                    }
                }
            }
        }
    }
    center
}

/// `filter_promiscuous_results` on a result list, given its query graph.
pub(crate) fn drop_promiscuous_results(qg: &Value, results: &mut Vec<Value>) {
    const MAX_C: usize = 10;
    if results.len() < MAX_C {
        return;
    }
    for qnode in get_promiscuous_qnodes(qg) {
        loop {
            let mut counter: indexmap_lite::OrderedMap<Vec<usize>> = Default::default();
            for (i, r) in results.iter().enumerate() {
                for k in node_binding_ids(r, &qnode) {
                    counter.entry(k.as_str().unwrap_or("")).push(i);
                }
            }
            let mut best: Option<&Vec<usize>> = None;
            for (_, idx) in counter.iter() {
                if idx.len() > best.map(|b| b.len()).unwrap_or(0) {
                    best = Some(idx);
                }
            }
            match best {
                Some(drop) if drop.len() > MAX_C => {
                    let drop: FxHashSet<usize> = drop.iter().copied().collect();
                    let old = std::mem::take(results);
                    *results = old.into_iter().enumerate().filter(|(i, _)| !drop.contains(i)).map(|(_, r)| r).collect();
                }
                _ => break,
            }
        }
    }
}

pub(crate) fn filter_promiscuous_results(response: &mut Value) {
    let message = message_mut(response);
    let qg = message.get("query_graph").cloned().unwrap_or(Value::Null);
    if let Some(Value::Array(results)) = message.get_mut("results") {
        drop_promiscuous_results(&qg, results);
    }
}

/// A tiny insertion-ordered map keyed by &str (defaultdict(list) stand-in).
mod indexmap_lite {
    use rustc_hash::FxHashMap;
    pub struct OrderedMap<'a, V> {
        index: FxHashMap<&'a str, usize>,
        items: Vec<(&'a str, V)>,
    }
    impl<'a, V> Default for OrderedMap<'a, V> {
        fn default() -> Self {
            Self { index: FxHashMap::default(), items: Vec::new() }
        }
    }
    impl<'a, V: Default> OrderedMap<'a, V> {
        pub fn entry(&mut self, k: &'a str) -> &mut V {
            let i = *self.index.entry(k).or_insert_with(|| {
                self.items.push((k, V::default()));
                self.items.len() - 1
            });
            &mut self.items[i].1
        }
        pub fn iter(&self) -> impl Iterator<Item = (&'a str, &V)> {
            self.items.iter().map(|(k, v)| (*k, v))
        }
    }
}

// --- filter_kgraph_orphans -------------------------------------------------

pub(crate) struct Keep<'a> {
    nodes: FxHashSet<&'a str>,
    edges: FxHashSet<&'a str>,
    aux: FxHashSet<&'a str>,
}

pub(crate) fn walk_edge<'a>(edge: &'a str, keep: &mut Keep<'a>, kg_edges: &'a Obj, aux: &'a Obj) -> Result<(), ()> {
    if !keep.edges.insert(edge) {
        return Ok(());
    }
    let Some(data) = kg_edges.get(edge) else { return Err(()) };
    let s = get(data, "subject").and_then(|v| v.as_str()).ok_or(())?;
    let o = get(data, "object").and_then(|v| v.as_str()).ok_or(())?;
    keep.nodes.insert(s);
    keep.nodes.insert(o);
    for ag in edge_support_graphs(data) {
        let ag = ag.as_str().unwrap_or("");
        if !aux.contains_key(ag) {
            return Err(());
        }
        walk_aux(ag, keep, kg_edges, aux)?;
    }
    Ok(())
}

pub(crate) fn walk_aux<'a>(ag: &'a str, keep: &mut Keep<'a>, kg_edges: &'a Obj, aux: &'a Obj) -> Result<(), ()> {
    if !keep.aux.insert(ag) {
        return Ok(());
    }
    for e in arr(aux.get(ag).and_then(|a| get(a, "edges"))) {
        let e = e.as_str().unwrap_or("");
        if !kg_edges.contains_key(e) {
            return Err(());
        }
        walk_edge(e, keep, kg_edges, aux)?;
    }
    Ok(())
}

pub fn filter_kgraph_orphans(message: &mut Obj) {
    let empty = Obj::new();
    let (keep_nodes, keep_edges, keep_aux): (FxHashSet<String>, FxHashSet<String>, FxHashSet<String>) = {
        let results = arr(message.get("results"));
        let aux = obj_or_empty(message.get("auxiliary_graphs")).unwrap_or(&empty);
        let kg_edges = obj_or_empty(message.get("knowledge_graph").and_then(|k| get(k, "edges"))).unwrap_or(&empty);
        let mut keep = Keep { nodes: Default::default(), edges: Default::default(), aux: Default::default() };
        let mut temp_edges: FxHashSet<&str> = Default::default();
        let mut temp_aux: FxHashSet<&str> = Default::default();
        for r in results {
            if let Some(Value::Object(nb)) = get(r, "node_bindings") {
                for b in nb.values() {
                    keep.nodes.extend(binding_ids(Some(b)).iter().filter_map(|v| v.as_str()));
                }
            }
        }
        for r in results {
            for a in arr(get(r, "analyses")) {
                if let Some(Value::Object(eb)) = get(a, "edge_bindings") {
                    for b in eb.values() {
                        temp_edges.extend(binding_ids(Some(b)).iter().filter_map(|v| v.as_str()));
                    }
                }
                if let Some(Value::Object(pb)) = get(a, "path_bindings") {
                    for b in pb.values() {
                        temp_aux.extend(binding_ids(Some(b)).iter().filter_map(|v| v.as_str()));
                    }
                }
                temp_aux.extend(arr(get(a, "support_graphs")).iter().filter_map(|v| v.as_str()));
            }
        }
        for e in temp_edges {
            let _ = walk_edge(e, &mut keep, kg_edges, aux);
        }
        for a in temp_aux {
            let _ = walk_aux(a, &mut keep, kg_edges, aux);
        }
        let own = |s: FxHashSet<&str>| s.into_iter().map(str::to_string).collect();
        (own(keep.nodes), own(keep.edges), own(keep.aux))
    };
    let kg = message
        .entry("knowledge_graph")
        .or_insert_with(|| json!({"nodes": {}, "edges": {}}));
    if !truthy(kg) {
        *kg = json!({"nodes": {}, "edges": {}});
    }
    if let Some(Value::Object(nodes)) = kg.get_mut("nodes") {
        nodes.retain(|k, _| keep_nodes.contains(k));
    }
    if let Some(Value::Object(edges)) = kg.get_mut("edges") {
        edges.retain(|k, _| keep_edges.contains(k));
    }
    if let Some(Value::Object(aux)) = message.get_mut("auxiliary_graphs") {
        aux.retain(|k, _| keep_aux.contains(k));
    }
    if !message.get("auxiliary_graphs").map(truthy).unwrap_or(false) {
        message.shift_remove("auxiliary_graphs");
    }
}

// --- query graphs -----------------------------------------------------------

pub(crate) fn normalize_query(q: &Value) -> Result<Value, MergeError> {
    let Some(Value::Object(nodes)) = get(q, "nodes") else {
        return err("KeyError: 'nodes'");
    };
    let mut nq_nodes = Obj::new();
    for (id, node) in nodes {
        let mut n = node.as_object().cloned().unwrap_or_default();
        if n.get("is_set") == Some(&Value::Bool(false)) {
            n.shift_remove("is_set");
        }
        match n.get("set_interpretation") {
            None | Some(Value::Null) => {
                n.shift_remove("set_interpretation");
            }
            Some(Value::String(s)) if s == "BATCH" => {
                n.shift_remove("set_interpretation");
            }
            _ => {}
        }
        for k in ["constraints", "member_ids"] {
            if let Some(v) = n.get(k) {
                let empty = match v {
                    Value::Array(a) => a.is_empty(),
                    Value::Object(o) => o.is_empty(),
                    Value::String(s) => s.is_empty(),
                    _ => false,
                };
                if empty {
                    n.shift_remove(k);
                }
            }
        }
        for k in ["ids", "categories"] {
            if matches!(n.get(k), Some(Value::Null)) {
                n.shift_remove(k);
            }
        }
        nq_nodes.insert(id.clone(), Value::Object(n));
    }
    let mut nq_edges = Obj::new();
    if let Some(Value::Object(edges)) = get(q, "edges") {
        for (id, edge) in edges {
            let mut e = edge.as_object().cloned().unwrap_or_default();
            match e.get("constraints") {
                Some(Value::Object(c)) => {
                    let c: Obj = c.iter().filter(|(_, v)| truthy(v)).map(|(k, v)| (k.clone(), v.clone())).collect();
                    if c.is_empty() {
                        e.shift_remove("constraints");
                    } else {
                        e.insert("constraints".into(), Value::Object(c));
                    }
                }
                Some(Value::Null) => {
                    e.shift_remove("constraints");
                }
                _ => {}
            }
            e.shift_remove("knowledge_type");
            if let Some(Value::Array(preds)) = e.get_mut("predicates") {
                for p in preds.iter_mut() {
                    if p.as_str() == Some("biolink:treats") {
                        *p = Value::String("biolink:treats_or_applied_or_studied_to_treat".into());
                    }
                }
            }
            nq_edges.insert(id.clone(), Value::Object(e));
        }
    }
    Ok(json!({"nodes": nq_nodes, "edges": nq_edges}))
}

pub(crate) fn queries_equivalent(a: &Value, b: &Value) -> Result<bool, MergeError> {
    Ok(normalize_query(a)? == normalize_query(b)?)
}

pub(crate) fn get_answer_node(qg: &Value) -> Option<String> {
    let mut answer = None;
    for (id, qnode) in get(qg, "nodes").and_then(|n| n.as_object()).into_iter().flatten() {
        if get(qnode, "ids").map(|v| v.is_null()).unwrap_or(true) {
            if answer.is_some() {
                return None;
            }
            answer = Some(id.clone());
        }
    }
    answer
}

pub(crate) fn qedge_qualifier_sets(qedge: &Value) -> Vec<Value> {
    let mut out = Vec::new();
    let constraints = get(qedge, "constraints").filter(|c| truthy(c));
    for set in arr(constraints.and_then(|c| get(c, "qualifiers"))) {
        if let Value::Object(set) = set {
            if !set.is_empty() {
                out.push(Value::Array(
                    set.iter()
                        .map(|(k, v)| json!({"qualifier_type_id": k, "qualifier_value": v}))
                        .collect(),
                ));
            }
        }
    }
    out
}

// --- merge_results_by_node ----------------------------------------------------

/// What an edge asserts: subject, predicate, object and qualifiers.
pub(crate) fn statement(edge: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    let none = Value::Null;
    let empty = Value::Array(vec![]);
    for k in ["subject", "predicate", "object"] {
        write_sorted(get(edge, k).unwrap_or(&none), &mut out);
        out.push(0);
    }
    let q = get(edge, "qualifiers").filter(|q| truthy(q)).unwrap_or(&empty);
    write_sorted(q, &mut out);
    out
}

pub(crate) fn support_attribute_mut(edge: &mut Value) -> Option<&mut Obj> {
    edge.get_mut("attributes")?.as_array_mut()?.iter_mut().find_map(|a| {
        let o = a.as_object_mut()?;
        (o.get("attribute_type_id").and_then(|v| v.as_str()) == Some(SUPPORT_GRAPHS)).then_some(o)
    })
}

pub(crate) fn support_attribute(edge: &Value) -> Option<&Obj> {
    arr(get(edge, "attributes")).iter().find_map(|a| {
        let o = a.as_object()?;
        (o.get("attribute_type_id").and_then(|v| v.as_str()) == Some(SUPPORT_GRAPHS)).then_some(o)
    })
}

pub(crate) struct QueryEdge {
    qedge_id: String,
    subject_pinned: Option<Value>,
    object_first_id: Option<Value>,
    predicate: Value,
    qualifiers: Option<Value>,
}

impl QueryEdge {
    pub(crate) fn from_qg(qg: &Value) -> Result<Self, MergeError> {
        let Some((qedge_id, qedge)) = get(qg, "edges").and_then(|e| e.as_object()).and_then(|e| e.iter().next()) else {
            return err("StopIteration: no query edge");
        };
        let nodes = get(qg, "nodes");
        let qnode = |k: &str| get(qedge, k).and_then(|v| v.as_str()).and_then(|id| nodes.and_then(|n| get(n, id)));
        let subject_pinned = qnode("subject")
            .and_then(|n| get(n, "ids"))
            .filter(|v| !v.is_null())
            .map(|ids| arr(Some(ids)).first().cloned().unwrap_or(Value::Null));
        let object_first_id = qnode("object").and_then(|n| get(n, "ids")).and_then(|ids| arr(Some(ids)).first().cloned());
        let predicate = arr(get(qedge, "predicates")).first().cloned().unwrap_or(Value::Null);
        let qualifiers = qedge_qualifier_sets(qedge).into_iter().next();
        Ok(Self { qedge_id: qedge_id.clone(), subject_pinned, object_first_id, predicate, qualifiers })
    }

    /// `_inferred_edge`
    pub(crate) fn inferred_edge(&self, target: &str, aux_ids: &[Value], answer: &Value) -> Value {
        let (s, o) = match &self.subject_pinned {
            Some(s) => (s.clone(), answer.clone()),
            None => (answer.clone(), self.object_first_id.clone().unwrap_or(Value::Null)),
        };
        let mut e = Obj::new();
        e.insert("subject".into(), s);
        e.insert("object".into(), o);
        e.insert("predicate".into(), self.predicate.clone());
        e.insert("knowledge_level".into(), "prediction".into());
        e.insert("agent_type".into(), "computational_model".into());
        e.insert("attributes".into(), json!([{"attribute_type_id": SUPPORT_GRAPHS, "value": aux_ids}]));
        e.insert(
            "sources".into(),
            json!([{"resource_id": format!("infores:shepherd-{target}"), "resource_role": "primary_knowledge_source"}]),
        );
        if let Some(q) = &self.qualifiers {
            if truthy(q) {
                e.insert("qualifiers".into(), q.clone());
            }
        }
        Value::Object(e)
    }
}

pub(crate) type EdgeSet = Vec<String>;

pub(crate) fn edgeset(result: &Value) -> EdgeSet {
    let mut s: Vec<String> = Vec::new();
    for a in arr(get(result, "analyses")) {
        s.extend(edge_binding_ids(a).iter().map(|v| v.as_str().unwrap_or("").to_string()));
    }
    s.sort_unstable();
    s.dedup();
    s
}

pub(crate) fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[derive(Default)]
pub(crate) struct Group {
    pub creative: Vec<Value>,
    pub lookup: Vec<Value>,
}

/// What merge_answer needs from the message it merges into, so the Value
/// port and the typed variant share one merge_answer.
pub(crate) trait Kg {
    /// A knowledge-graph edge, as a Value.
    fn edge_view(&self, id: &str) -> Option<Cow<'_, Value>>;
    /// An aux graph's edge ids (empty when it is missing).
    fn aux_edge_ids(&self, id: &str) -> Vec<String>;
    fn insert_aux(&mut self, id: String, aux: Value);
    fn insert_edge(&mut self, id: String, edge: Value);
    /// Append `aux_ids` to an edge's support_graphs attribute.
    fn extend_support(&mut self, id: &str, aux_ids: &[Value]);
}

pub(crate) struct ValueKg<'m>(pub &'m mut Obj);

impl Kg for ValueKg<'_> {
    fn edge_view(&self, id: &str) -> Option<Cow<'_, Value>> {
        self.0["knowledge_graph"]["edges"].get(id).map(Cow::Borrowed)
    }
    fn aux_edge_ids(&self, id: &str) -> Vec<String> {
        let edges = self.0.get("auxiliary_graphs").and_then(|a| get(a, id)).and_then(|a| get(a, "edges"));
        arr(edges).iter().map(|v| v.as_str().unwrap_or("").to_string()).collect()
    }
    fn insert_aux(&mut self, id: String, aux: Value) {
        let slot = self.0.entry("auxiliary_graphs").or_insert_with(|| Value::Object(Obj::new()));
        if slot.is_null() {
            *slot = Value::Object(Obj::new());
        }
        slot.as_object_mut().unwrap().insert(id, aux);
    }
    fn insert_edge(&mut self, id: String, edge: Value) {
        self.0["knowledge_graph"]["edges"].as_object_mut().unwrap().insert(id, edge);
    }
    fn extend_support(&mut self, id: &str, aux_ids: &[Value]) {
        let edge = self.0["knowledge_graph"]["edges"].get_mut(id).unwrap();
        let support = support_attribute_mut(edge).unwrap();
        let mut value = arr(support.get("value")).to_vec();
        value.extend(aux_ids.iter().cloned());
        support.insert("value".into(), Value::Array(value));
    }
}

pub(crate) fn merge_answer(
    target: &str,
    kg: &mut impl Kg,
    qe: &QueryEdge,
    answer: &[Value],
    mut group: Group,
    qnode_ids: &[String],
) -> Value {
    let source = format!("infores:shepherd-{target}");
    let lookup_edgesets: FxHashSet<EdgeSet> = group.lookup.iter().map(edgeset).collect();
    // _earlier_inferred_edges
    let mut earlier: FxHashMap<Vec<u8>, String> = FxHashMap::default();
    let mut creative_edgesets: FxHashSet<EdgeSet> = FxHashSet::default();
    for r in &group.lookup {
        for a in arr(get(r, "analyses")) {
            for eid in edge_binding_ids(a) {
                let eid = eid.as_str().unwrap_or("");
                let Some(edge) = kg.edge_view(eid) else { continue };
                let Some(support) = support_attribute(&edge) else { continue };
                let ours = arr(get(&edge, "sources")).iter().any(|s| {
                    get(s, "resource_id").and_then(|v| v.as_str()) == Some(source.as_str())
                        && get(s, "resource_role").and_then(|v| v.as_str()) == Some("primary_knowledge_source")
                });
                if !ours {
                    continue;
                }
                let stmt = statement(&edge);
                if earlier.contains_key(&stmt) {
                    continue;
                }
                for aux_id in arr(support.get("value")) {
                    let mut s = aux_id.as_str().map(|a| kg.aux_edge_ids(a)).unwrap_or_default();
                    s.sort_unstable();
                    s.dedup();
                    creative_edgesets.insert(s);
                }
                earlier.insert(stmt, eid.to_string());
            }
        }
    }
    let creative: Vec<Value> = std::mem::take(&mut group.creative)
        .into_iter()
        .filter(|r| {
            let es = edgeset(r);
            if lookup_edgesets.contains(&es) || creative_edgesets.contains(&es) {
                return false;
            }
            creative_edgesets.insert(es);
            true
        })
        .collect();

    let mut node_bindings = Obj::new();
    for q in qnode_ids {
        let ids: Vec<&Value> = creative.iter().chain(&group.lookup).flat_map(|r| node_binding_ids(r, q)).collect();
        if !ids.is_empty() {
            node_bindings.insert(q.clone(), make_binding(ids));
        }
    }

    let mut aux_ids: Vec<Value> = Vec::new();
    for r in &creative {
        for a in arr(get(r, "analyses")) {
            let edges = edge_binding_ids(a);
            if edges.is_empty() {
                continue;
            }
            let id = new_id();
            kg.insert_aux(id.clone(), json!({ "edges": edges }));
            aux_ids.push(Value::String(id));
        }
    }

    let mut knowledge_edge_ids: Vec<Value> = Vec::new();
    if !aux_ids.is_empty() {
        for nid in answer {
            let edge = qe.inferred_edge(target, &aux_ids, nid);
            if let Some(existing) = earlier.get(&statement(&edge)) {
                kg.extend_support(existing, &aux_ids);
                continue;
            }
            let id = new_id();
            kg.insert_edge(id.clone(), edge);
            knowledge_edge_ids.push(Value::String(id));
        }
    }

    let mut edge_bindings = Obj::new();
    if !knowledge_edge_ids.is_empty() {
        add_binding_ids(&mut edge_bindings, &qe.qedge_id, &knowledge_edge_ids);
    }
    for r in &group.lookup {
        for a in arr(get(r, "analyses")) {
            if let Some(Value::Object(eb)) = get(a, "edge_bindings") {
                for (q, b) in eb {
                    add_binding_ids(&mut edge_bindings, q, binding_ids(Some(b)));
                }
            }
        }
    }
    let mut merged = Obj::new();
    merged.insert("node_bindings".into(), Value::Object(node_bindings));
    if !edge_bindings.is_empty() {
        merged.insert(
            "analyses".into(),
            json!([{"resource_id": format!("infores:shepherd-{target}"), "edge_bindings": edge_bindings}]),
        );
    }
    Value::Object(merged)
}

/// `merge_results_by_node`'s grouping and merging: the new results, in
/// group order.
pub(crate) fn merge_grouped(
    target: &str,
    kg: &mut impl Kg,
    qg: &Value,
    merge_qnode: &str,
    creative: Vec<Value>,
    lookup: Vec<Value>,
) -> Result<Vec<Value>, MergeError> {
    // group_results_by_qnode: keyed by the frozenset of bound ids, in first-seen order.
    let mut index: FxHashMap<Vec<String>, usize> = FxHashMap::default();
    let mut groups: Vec<(Vec<Value>, Group)> = Vec::new();
    for (results, is_lookup) in [(creative, false), (lookup, true)] {
        for r in results {
            let ids = node_binding_ids(&r, merge_qnode);
            let mut key: Vec<String> = ids.iter().map(|v| v.as_str().unwrap_or("").to_string()).collect();
            key.sort_unstable();
            key.dedup();
            let i = *index.entry(key).or_insert_with(|| {
                // the answer's ids, as the frozenset holds them
                let mut seen = FxHashSet::default();
                let answer: Vec<Value> = ids.iter().filter(|v| seen.insert(*v)).cloned().collect();
                groups.push((answer, Group::default()));
                groups.len() - 1
            });
            let g = &mut groups[i].1;
            if is_lookup {
                g.lookup.push(r)
            } else {
                g.creative.push(r)
            }
        }
    }
    let qnode_ids: Vec<String> = qg["nodes"].as_object().map(|n| n.keys().cloned().collect()).unwrap_or_default();
    let qe = QueryEdge::from_qg(qg)?;
    let mut out = Vec::with_capacity(groups.len());
    for (answer, group) in groups {
        out.push(merge_answer(target, kg, &qe, &answer, group, &qnode_ids));
    }
    Ok(out)
}

pub(crate) fn merge_results_by_node(target: &str, message: &mut Obj, merge_qnode: &str, lookup: Vec<Value>) -> Result<(), MergeError> {
    let creative = take_list(message.get_mut("results"));
    let qg = message["query_graph"].clone();
    let out = merge_grouped(target, &mut ValueKg(message), &qg, merge_qnode, creative, lookup)?;
    message.insert("results".into(), Value::Array(out));
    Ok(())
}

// --- merge_pass ---------------------------------------------------------------

pub struct PassStats {
    pub aux_warnings: usize,
    /// merge_pass's steps, named as python_merge.py names them.
    pub seconds: std::collections::BTreeMap<&'static str, f64>,
}

impl PassStats {
    pub(crate) fn lap(&mut self, k: &'static str, since: std::time::Instant) -> std::time::Instant {
        let now = std::time::Instant::now();
        *self.seconds.entry(k).or_default() += (now - since).as_secs_f64();
        now
    }
}

/// `merge_pass`: fold `callbacks` into `response`; returns the new response.
pub fn merge_pass(
    target: &str,
    original_qg: &Value,
    mut response: Value,
    callbacks: Vec<Value>,
) -> Result<(Value, PassStats), MergeError> {
    let mut stats = PassStats { aux_warnings: 0, seconds: Default::default() };
    let t = std::time::Instant::now();
    let source = format!("infores:shepherd-{target}");
    let aggregator = json!({
        "resource_id": source,
        "resource_role": "aggregator_knowledge_source",
        "upstream_resource_ids": ["infores:retriever"],
    });
    let resp_msg = message_mut(&mut response);
    let mut kgraph = Obj::new();
    kgraph.insert("nodes".into(), Value::Object(Obj::new()));
    kgraph.insert("edges".into(), Value::Object(Obj::new()));
    let acc_kg = match resp_msg.remove("knowledge_graph") {
        Some(Value::Object(kg)) if !kg.is_empty() => kg,
        _ => serde_json::from_value(json!({"nodes": {}, "edges": {}})).unwrap(),
    };
    merge_kgraph(&mut kgraph, acc_kg, &aggregator)?;
    let t = stats.lap("merge_kgraph", t);
    let mut merged_aux = Obj::new();
    merge_aux_graphs(&mut merged_aux, resp_msg.remove("auxiliary_graphs"), &mut stats.aux_warnings);

    let is_creative = get(original_qg, "edges").is_some();
    let answer_node = if is_creative { get_answer_node(original_qg) } else { None };
    let mut lookup_results = take_list(resp_msg.get_mut("results"));
    let mut creative_results = Vec::new();
    let mut last: Option<Value> = None;
    let mut t = t;
    for mut cb in callbacks {
        t = stats.lap("other", t);
        filter_repeated_nodes(&mut cb)?;
        t = stats.lap("filter_repeated_nodes", t);
        filter_promiscuous_results(&mut cb);
        t = stats.lap("filter_promiscuous_results", t);
        let is_last_candidate = is_creative && answer_node.is_none();
        let snapshot = if is_last_candidate { Some(cb.clone()) } else { None };
        let m = message_mut(&mut cb);
        let kg = match m.remove("knowledge_graph") {
            Some(Value::Object(kg)) if !kg.is_empty() => kg,
            _ => serde_json::from_value(json!({"nodes": {}, "edges": {}})).unwrap(),
        };
        t = stats.lap("other", t);
        merge_kgraph(&mut kgraph, kg, &aggregator)?;
        t = stats.lap("merge_kgraph", t);
        merge_aux_graphs(&mut merged_aux, m.remove("auxiliary_graphs"), &mut stats.aux_warnings);
        if is_creative {
            let qg = m.get("query_graph").cloned().unwrap_or(Value::Null);
            if queries_equivalent(&qg, original_qg)? {
                match m.remove("results") {
                    Some(Value::Array(r)) => lookup_results.extend(r),
                    _ => return err("TypeError: results is not a list"),
                }
            } else {
                creative_results.extend(take_list(m.get_mut("results")));
            }
        }
        last = snapshot;
        t = stats.lap("other", t);
        drop(cb);
        t = stats.lap("drop_callback", t);
    }

    let mut message = Obj::new();
    message.insert("query_graph".into(), original_qg.clone());
    message.insert("knowledge_graph".into(), Value::Object(kgraph));
    message.insert("results".into(), Value::Array(creative_results));
    if !merged_aux.is_empty() {
        message.insert("auxiliary_graphs".into(), Value::Object(merged_aux));
    }
    if is_creative {
        let Some(answer_node) = answer_node else {
            // A direct lookup outside of a creative query: the latest callback.
            // (The benchmark workloads never take this path.)
            return Ok((last.unwrap_or(response), stats));
        };
        let t = std::time::Instant::now();
        merge_results_by_node(target, &mut message, &answer_node, lookup_results)?;
        stats.lap("merge_results_by_node", t);
    } else if let Some(Value::Object(paths)) = get(original_qg, "paths") {
        let og_path = paths.values().next();
        if og_path.and_then(|p| get(p, "subject")).map(|v| v.is_null()).unwrap_or(true)
            || og_path.and_then(|p| get(p, "object")).map(|v| v.is_null()).unwrap_or(true)
        {
            return err("KeyError: Missing either subject or object from path.");
        }
        message.insert("results".into(), Value::Array(lookup_results));
    } else {
        return err("TypeError: Unsupported query type.");
    }
    let mut out = Obj::new();
    out.insert("message".into(), Value::Object(message));
    Ok((Value::Object(out), stats))
}

// --- the callback, before merging ---------------------------------------------

/// `read_callback_response`'s normalisation plus `take_callback_logs`' pop.
pub fn prepare_callback(mut cb: Value) -> Result<(Value, usize), MergeError> {
    let Some(o) = cb.as_object_mut() else {
        return err("callback is not a JSON object");
    };
    let logs = match o.shift_remove("logs") {
        Some(Value::Array(l)) => l.len(),
        _ => 0,
    };
    if !matches!(o.get("message"), Some(Value::Object(_))) {
        o.insert("message".into(), Value::Object(Obj::new()));
    }
    let m = o.get_mut("message").unwrap().as_object_mut().unwrap();
    if m.get("results").map(|v| v.is_null()).unwrap_or(true) {
        m.insert("results".into(), Value::Array(vec![]));
    }
    if m.get("knowledge_graph").map(|v| v.is_null()).unwrap_or(true) {
        m.insert("knowledge_graph".into(), json!({"nodes": {}, "edges": {}}));
    }
    Ok((cb, logs))
}

// --- prepare_stored_response ---------------------------------------------------

pub(crate) const ENVELOPE_AND_QUERY_ONLY: [&str; 8] =
    ["schema_version", "biolink_version", "parameters", "logs", "callback", "submitter", "log_level", "bypass_cache"];

pub(crate) fn strip_empty(o: &mut Obj, forbidden: &[&str]) {
    o.retain(|k, v| !(v.is_null() || (forbidden.contains(&k.as_str()) && !truthy(v))));
}

pub(crate) fn normalize_query_graph(qg: &mut Value) {
    let Some(qg) = qg.as_object_mut() else { return };
    for key in ["nodes", "edges", "paths"] {
        match qg.get_mut(key) {
            Some(Value::Null) => {
                qg.shift_remove(key);
            }
            Some(Value::Object(container)) => {
                for el in container.values_mut() {
                    let Some(el) = el.as_object_mut() else { continue };
                    if let Some(Value::Object(c)) = el.get_mut("constraints") {
                        strip_empty(c, &["attributes", "qualifiers"]);
                    }
                    strip_empty(el, &["ids", "categories", "member_ids", "constraints", "predicates"]);
                    if let Some(Value::Array(cs)) = el.get_mut("constraints") {
                        for c in cs.iter_mut().filter_map(|c| c.as_object_mut()) {
                            strip_empty(c, &[]);
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

pub(crate) fn prune_analysis(a: &mut Obj) {
    for k in ["edge_bindings", "path_bindings", "support_graphs", "attributes"] {
        if a.get(k).map(|v| !truthy(v)).unwrap_or(false) {
            a.shift_remove(k);
        }
    }
    for k in ["score", "scoring_method"] {
        if matches!(a.get(k), Some(Value::Null)) {
            a.shift_remove(k);
        }
    }
    for k in ["edge_bindings", "path_bindings"] {
        let Some(Value::Object(b)) = a.get_mut(k) else { continue };
        if b.is_empty() {
            continue;
        }
        b.retain(|_, v| !binding_ids(Some(v)).is_empty());
        if b.is_empty() {
            a.shift_remove(k);
        }
    }
}

pub(crate) fn prune_edge(e: &mut Obj) {
    if e.get("qualifiers").map(|v| !truthy(v)).unwrap_or(false) {
        e.shift_remove("qualifiers");
    }
    if let Some(Value::Array(sources)) = e.get_mut("sources") {
        for s in sources.iter_mut().filter_map(|s| s.as_object_mut()) {
            for k in ["upstream_resource_ids", "source_record_urls"] {
                if s.get(k).map(|v| !truthy(v)).unwrap_or(false) {
                    s.shift_remove(k);
                }
            }
        }
    }
    if e.get("attributes").map(|v| v.is_null()).unwrap_or(true) {
        e.shift_remove("attributes");
    }
}

pub fn prepare_stored_response(response: &mut Value) {
    let Some(r) = response.as_object_mut() else { return };
    for k in ENVELOPE_AND_QUERY_ONLY {
        r.shift_remove(k);
    }
    r.retain(|_, v| !v.is_null());
    let Some(Value::Object(m)) = r.get_mut("message") else { return };
    m.retain(|_, v| !v.is_null());
    if m.get("auxiliary_graphs").map(|v| !truthy(v)).unwrap_or(false) {
        m.shift_remove("auxiliary_graphs");
    }
    if let Some(Value::Object(aux)) = m.get_mut("auxiliary_graphs") {
        for a in aux.values_mut().filter_map(|a| a.as_object_mut()) {
            a.shift_remove("attributes");
        }
    }
    if let Some(Value::Array(results)) = m.get_mut("results") {
        for r in results.iter_mut().filter_map(|r| r.as_object_mut()) {
            if let Some(Value::Array(analyses)) = r.get_mut("analyses") {
                for a in analyses.iter_mut().filter_map(|a| a.as_object_mut()) {
                    prune_analysis(a);
                }
                analyses.retain(|a| get(a, "edge_bindings").map(truthy).unwrap_or(false) || get(a, "path_bindings").map(truthy).unwrap_or(false));
                if analyses.is_empty() {
                    r.shift_remove("analyses");
                }
            }
        }
    }
    if let Some(Value::Object(kg)) = m.get_mut("knowledge_graph") {
        if let Some(Value::Object(edges)) = kg.get_mut("edges") {
            for e in edges.values_mut().filter_map(|e| e.as_object_mut()) {
                prune_edge(e);
            }
        }
    }
    if let Some(qg) = m.get_mut("query_graph") {
        normalize_query_graph(qg);
    }
}

#[allow(dead_code)]
pub fn debug_dump(v: &Value) {
    let mut out = std::io::stderr();
    let _ = writeln!(out, "{}", serde_json::to_string_pretty(v).unwrap());
}

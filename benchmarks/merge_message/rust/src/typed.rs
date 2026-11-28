//! The typed variant of the merge pass: the same algorithm as merge.rs, on a
//! lazy JSON tree whose leaves stay slices of the decompressed input.
//!
//! Nearly all of a callback's bytes -- attribute values, publication lists,
//! node synonyms -- are moved by the merge, never read. So a knowledge-graph
//! node or edge is kept as raw text until the merge needs to look inside it,
//! and then expanded only one level (an object into its fields, a list into
//! its elements, each still raw). The merged response is written by copying
//! the raw slices back out. Results are parsed into serde_json Values: the
//! merge reads all of them and rebuilds the creative ones.
//!
//! Only the creative-query path with one answer node is covered (the path
//! every ARAGORN creative query takes). Anything else -- and any shape the
//! visitors can't take -- returns an error, and the runner falls back to the
//! Value port for that pass.

use crate::merge::{
    self, arr, drop_promiscuous_results, drop_repeated_node_results, get, get_answer_node, merge_grouped, truthy,
    Kg, MergeError, Obj, SUPPORT_GRAPHS,
};
use indexmap::IndexMap;
use crate::canon;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;
use serde_json::Value;
use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;

pub type Key<'a> = Cow<'a, str>;
pub type TMap<'a> = IndexMap<Key<'a>, J<'a>, FxBuildHasher>;

fn err<T>(msg: impl Into<String>) -> Result<T, MergeError> {
    Err(MergeError(msg.into()))
}

// --- the lazy tree --------------------------------------------------------------

/// A JSON value: raw input text, an owned Value, or a list/object expanded
/// one level with lazy children.
#[derive(Clone, Debug)]
pub enum J<'a> {
    Raw(&'a RawValue),
    Val(Value),
    List(Vec<J<'a>>),
    Obj(LObj<'a>),
}

/// An object's fields in input order.
#[derive(Clone, Debug, Default)]
pub struct LObj<'a>(pub Vec<(Key<'a>, J<'a>)>);

fn first_byte(s: &str) -> u8 {
    s.bytes().find(|b| !b.is_ascii_whitespace()).unwrap_or(b'n')
}

fn write_key(k: &str, out: &mut Vec<u8>) {
    serde_json::to_writer(&mut *out, k).unwrap();
}

impl<'a> J<'a> {
    pub fn truthy(&self) -> bool {
        match self {
            J::Raw(r) => {
                let s = r.get().trim();
                match first_byte(s) {
                    b'n' | b'f' => false,
                    b't' => true,
                    b'"' => s.len() > 2,
                    b'[' | b'{' => !matches!(first_byte(&s[1..]), b']' | b'}'),
                    _ => s.parse::<f64>().map(|f| f != 0.0).unwrap_or(true),
                }
            }
            J::Val(v) => truthy(v),
            J::List(l) => !l.is_empty(),
            J::Obj(o) => !o.0.is_empty(),
        }
    }

    pub fn is_null(&self) -> bool {
        match self {
            J::Raw(r) => r.get().trim() == "null",
            J::Val(v) => v.is_null(),
            _ => false,
        }
    }

    /// Expand into an object (one level) and return it; None if not one.
    pub fn obj(&mut self) -> Option<&mut LObj<'a>> {
        match self {
            J::Raw(r) => {
                let r: &'a RawValue = r;
                if first_byte(r.get()) != b'{' {
                    return None;
                }
                *self = J::Obj(serde_json::from_str(r.get()).ok()?);
            }
            J::Val(Value::Object(m)) => {
                let m = std::mem::take(m);
                *self = J::Obj(LObj(m.into_iter().map(|(k, v)| (Cow::Owned(k), J::Val(v))).collect()));
            }
            J::Obj(_) => {}
            _ => return None,
        }
        match self {
            J::Obj(o) => Some(o),
            _ => unreachable!(),
        }
    }

    /// Expand into a list (one level) and return it; None if not one.
    pub fn list(&mut self) -> Option<&mut Vec<J<'a>>> {
        match self {
            J::Raw(r) => {
                let r: &'a RawValue = r;
                if first_byte(r.get()) != b'[' {
                    return None;
                }
                let items: Vec<&'a RawValue> = serde_json::from_str(r.get()).ok()?;
                *self = J::List(items.into_iter().map(J::Raw).collect());
            }
            J::Val(Value::Array(a)) => {
                let a = std::mem::take(a);
                *self = J::List(a.into_iter().map(J::Val).collect());
            }
            J::List(_) => {}
            _ => return None,
        }
        match self {
            J::List(l) => Some(l),
            _ => unreachable!(),
        }
    }

    /// The whole subtree as a Value.
    pub fn value(&self) -> Value {
        match self {
            J::Raw(r) => serde_json::from_str(r.get()).unwrap(),
            J::Val(v) => v.clone(),
            J::List(l) => Value::Array(l.iter().map(J::value).collect()),
            J::Obj(o) => Value::Object(o.0.iter().map(|(k, v)| (k.to_string(), v.value())).collect()),
        }
    }

    pub fn view(&self) -> Cow<'_, Value> {
        match self {
            J::Val(v) => Cow::Borrowed(v),
            _ => Cow::Owned(self.value()),
        }
    }

    /// Whether this is the JSON string `s`.
    pub fn is_str(&self, s: &str) -> bool {
        match self {
            J::Raw(r) => {
                let t = r.get().trim();
                if t.len() == s.len() + 2 && t.as_bytes()[0] == b'"' && &t[1..t.len() - 1] == s {
                    return true;
                }
                // escapes: compare decoded
                t.contains('\\') && serde_json::from_str::<String>(t).map(|x| x == s).unwrap_or(false)
            }
            J::Val(Value::String(x)) => x == s,
            _ => false,
        }
    }

    /// Raw text that certainly doesn't contain `needle` (no escapes either),
    /// so a field or value spelled `needle` can't be in it.
    fn raw_lacks(&self, needle: &str) -> bool {
        match self {
            J::Raw(r) => {
                let t = r.get();
                !t.contains(needle) && !t.contains('\\')
            }
            _ => false,
        }
    }

    /// The canonical hash combine_unique de-duplicates on.
    fn canon_hash(&self) -> Option<canon::H> {
        match self {
            J::Raw(r) => canon::hash(r.get()),
            _ => {
                let mut buf = Vec::new();
                self.write(&mut buf);
                canon::hash(std::str::from_utf8(&buf).ok()?)
            }
        }
    }

    pub fn write(&self, out: &mut Vec<u8>) {
        match self {
            J::Raw(r) => out.extend_from_slice(r.get().as_bytes()),
            J::Val(v) => serde_json::to_writer(&mut *out, v).unwrap(),
            J::List(l) => {
                out.push(b'[');
                for (i, x) in l.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    x.write(out);
                }
                out.push(b']');
            }
            J::Obj(o) => o.write(out),
        }
    }
}

impl<'a> LObj<'a> {
    fn idx(&self, k: &str) -> Option<usize> {
        self.0.iter().position(|(kk, _)| kk == k)
    }
    pub fn get(&self, k: &str) -> Option<&J<'a>> {
        self.idx(k).map(|i| &self.0[i].1)
    }
    pub fn get_mut(&mut self, k: &str) -> Option<&mut J<'a>> {
        self.idx(k).map(|i| &mut self.0[i].1)
    }
    pub fn set(&mut self, k: &str, v: J<'a>) {
        match self.idx(k) {
            Some(i) => self.0[i].1 = v,
            None => self.0.push((Cow::Owned(k.to_string()), v)),
        }
    }
    pub fn remove(&mut self, k: &str) -> Option<J<'a>> {
        self.idx(k).map(|i| self.0.remove(i).1)
    }
    pub fn write(&self, out: &mut Vec<u8>) {
        out.push(b'{');
        for (i, (k, v)) in self.0.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            write_key(k, out);
            out.push(b':');
            v.write(out);
        }
        out.push(b'}');
    }
}

fn write_map(m: &TMap, out: &mut Vec<u8>) {
    out.push(b'{');
    for (i, (k, v)) in m.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write_key(k, out);
        out.push(b':');
        v.write(out);
    }
    out.push(b'}');
}

// --- parsing -------------------------------------------------------------------------

/// An object key, borrowed from the input unless it has escapes.
struct BKey<'a>(Key<'a>);

impl<'de: 'a, 'a> Deserialize<'de> for BKey<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V<'a>(PhantomData<&'a ()>);
        impl<'de: 'a, 'a> Visitor<'de> for V<'a> {
            type Value = BKey<'a>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a key")
            }
            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<BKey<'a>, E> {
                Ok(BKey(Cow::Borrowed(v)))
            }
            fn visit_str<E>(self, v: &str) -> Result<BKey<'a>, E> {
                Ok(BKey(Cow::Owned(v.to_string())))
            }
        }
        d.deserialize_str(V(PhantomData))
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for LObj<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V<'a>(PhantomData<&'a ()>);
        impl<'de: 'a, 'a> Visitor<'de> for V<'a> {
            type Value = LObj<'a>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut m: M) -> Result<LObj<'a>, M::Error> {
                let mut o = LObj(Vec::with_capacity(m.size_hint().unwrap_or(8)));
                while let Some(BKey(k)) = m.next_key()? {
                    let v: &'de RawValue = m.next_value()?;
                    // a repeated key: the last value, in the first one's place
                    match o.idx(&k) {
                        Some(i) => o.0[i].1 = J::Raw(v),
                        None => o.0.push((k, J::Raw(v))),
                    }
                }
                Ok(o)
            }
        }
        d.deserialize_map(V(PhantomData))
    }
}

/// `{id: <raw>}`, or None for null.
struct MapDe<'a>(Option<TMap<'a>>);

impl<'de: 'a, 'a> Deserialize<'de> for MapDe<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V<'a>(PhantomData<&'a ()>);
        impl<'de: 'a, 'a> Visitor<'de> for V<'a> {
            type Value = MapDe<'a>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an object or null")
            }
            fn visit_unit<E>(self) -> Result<MapDe<'a>, E> {
                Ok(MapDe(None))
            }
            fn visit_map<M: MapAccess<'de>>(self, mut m: M) -> Result<MapDe<'a>, M::Error> {
                let mut out = TMap::with_capacity_and_hasher(m.size_hint().unwrap_or(0), FxBuildHasher);
                while let Some(BKey(k)) = m.next_key()? {
                    let v: &'de RawValue = m.next_value()?;
                    out.insert(k, J::Raw(v));
                }
                Ok(MapDe(Some(out)))
            }
        }
        d.deserialize_any(V(PhantomData))
    }
}

/// A message's knowledge graph: its nodes and edges, or a reason it can't be
/// used (`bad`: present and non-empty but missing either, as Python would
/// raise on).
#[derive(Default)]
pub struct TKg<'a> {
    pub nodes: Option<TMap<'a>>,
    pub edges: Option<TMap<'a>>,
    pub nonempty: bool,
}

struct KgDe<'a>(Option<TKg<'a>>);

impl<'de: 'a, 'a> Deserialize<'de> for KgDe<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V<'a>(PhantomData<&'a ()>);
        impl<'de: 'a, 'a> Visitor<'de> for V<'a> {
            type Value = KgDe<'a>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a knowledge graph or null")
            }
            fn visit_unit<E>(self) -> Result<KgDe<'a>, E> {
                Ok(KgDe(None))
            }
            fn visit_map<M: MapAccess<'de>>(self, mut m: M) -> Result<KgDe<'a>, M::Error> {
                let mut kg = TKg::default();
                while let Some(BKey(k)) = m.next_key()? {
                    kg.nonempty = true;
                    match &*k {
                        "nodes" => kg.nodes = m.next_value::<MapDe>()?.0,
                        "edges" => kg.edges = m.next_value::<MapDe>()?.0,
                        _ => {
                            m.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(KgDe(Some(kg)))
            }
        }
        d.deserialize_any(V(PhantomData))
    }
}

/// What the merge reads of a stored message.
#[derive(Default)]
pub struct TDoc<'a> {
    pub query_graph: Option<&'a RawValue>,
    pub kg: Option<TKg<'a>>,
    pub results: Option<Value>,
    pub aux: Option<TMap<'a>>,
}

struct MsgDe<'a>(TDoc<'a>);

impl<'de: 'a, 'a> Deserialize<'de> for MsgDe<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V<'a>(PhantomData<&'a ()>);
        impl<'de: 'a, 'a> Visitor<'de> for V<'a> {
            type Value = MsgDe<'a>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a message")
            }
            // A message that isn't an object is replaced with {}, as
            // read_callback_response does.
            fn visit_unit<E>(self) -> Result<MsgDe<'a>, E> {
                Ok(MsgDe(TDoc::default()))
            }
            fn visit_bool<E>(self, _: bool) -> Result<MsgDe<'a>, E> {
                Ok(MsgDe(TDoc::default()))
            }
            fn visit_str<E>(self, _: &str) -> Result<MsgDe<'a>, E> {
                Ok(MsgDe(TDoc::default()))
            }
            fn visit_i64<E>(self, _: i64) -> Result<MsgDe<'a>, E> {
                Ok(MsgDe(TDoc::default()))
            }
            fn visit_u64<E>(self, _: u64) -> Result<MsgDe<'a>, E> {
                Ok(MsgDe(TDoc::default()))
            }
            fn visit_f64<E>(self, _: f64) -> Result<MsgDe<'a>, E> {
                Ok(MsgDe(TDoc::default()))
            }
            fn visit_seq<S: SeqAccess<'de>>(self, mut s: S) -> Result<MsgDe<'a>, S::Error> {
                while s.next_element::<IgnoredAny>()?.is_some() {}
                Ok(MsgDe(TDoc::default()))
            }
            fn visit_map<M: MapAccess<'de>>(self, mut m: M) -> Result<MsgDe<'a>, M::Error> {
                let mut doc = TDoc::default();
                while let Some(BKey(k)) = m.next_key()? {
                    match &*k {
                        "query_graph" => doc.query_graph = Some(m.next_value()?),
                        "knowledge_graph" => doc.kg = m.next_value::<KgDe>()?.0,
                        "results" => doc.results = Some(m.next_value()?),
                        "auxiliary_graphs" => doc.aux = m.next_value::<MapDe>()?.0,
                        _ => {
                            m.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(MsgDe(doc))
            }
        }
        d.deserialize_any(V(PhantomData))
    }
}

struct DocDe<'a>(TDoc<'a>);

impl<'de: 'a, 'a> Deserialize<'de> for DocDe<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V<'a>(PhantomData<&'a ()>);
        impl<'de: 'a, 'a> Visitor<'de> for V<'a> {
            type Value = DocDe<'a>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a TRAPI response object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut m: M) -> Result<DocDe<'a>, M::Error> {
                let mut doc = TDoc::default();
                while let Some(BKey(k)) = m.next_key()? {
                    if k == "message" {
                        doc = m.next_value::<MsgDe>()?.0;
                    } else {
                        m.next_value::<IgnoredAny>()?;
                    }
                }
                Ok(DocDe(doc))
            }
        }
        d.deserialize_map(V(PhantomData))
    }
}

/// Parse a stored response or callback (already UTF-8 checked).
pub fn parse(text: &str) -> Result<TDoc<'_>, MergeError> {
    serde_json::from_str::<DocDe>(text).map(|d| d.0).map_err(|e| MergeError(format!("parse: {e}")))
}

// --- merge_kgraph ---------------------------------------------------------------------

/// `combine_unique_dicts`, keeping each kept element as it came. Elements
/// are matched on their canonical hash (canon.rs), and a match is confirmed:
/// identical raw text, or else equal Values.
fn combine_unique<'a>(existing: &mut J<'a>, new: J<'a>) -> Result<(), MergeError> {
    let mut new = new;
    let (Some(a), Some(b)) = (existing.list().map(std::mem::take), new.list().map(std::mem::take)) else {
        return err("combine_unique_dicts on a non-list");
    };
    let mut seen: FxHashMap<canon::H, Vec<usize>> = FxHashMap::default();
    let mut out: Vec<J<'a>> = Vec::with_capacity(a.len() + b.len());
    for d in a.into_iter().chain(b) {
        let h = d.canon_hash().ok_or_else(|| MergeError("unhashable list element".into()))?;
        let dup = seen.get(&h).is_some_and(|idx| idx.iter().any(|&i| same(&out[i], &d)));
        if !dup {
            seen.entry(h).or_default().push(out.len());
            out.push(d);
        }
    }
    *existing = J::List(out);
    Ok(())
}

fn same(x: &J, y: &J) -> bool {
    if let (J::Raw(a), J::Raw(b)) = (x, y) {
        if a.get() == b.get() {
            return true;
        }
    }
    x.view() == y.view()
}

/// `is_support_edge` on an expanded edge.
fn is_support(edge: &mut LObj) -> bool {
    let Some(attrs) = edge.get_mut("attributes") else { return false };
    if attrs.raw_lacks("support_graphs") {
        return false;
    }
    let Some(list) = attrs.list() else { return false };
    list.iter_mut().any(|a| {
        a.obj().is_some_and(|o| {
            o.get("attribute_type_id").is_some_and(|t| t.is_str(SUPPORT_GRAPHS)) && o.get("value").is_some_and(J::truthy)
        })
    })
}

/// Whether `list` holds `v` (dict equality): by canonical hash, confirmed.
fn contains_value(list: &[J], v: &Value, v_hash: canon::H) -> bool {
    list.iter().any(|x| {
        !x.raw_lacks("aggregator_knowledge_source") && x.canon_hash() == Some(v_hash) && x.view().as_ref() == v
    })
}

pub fn merge_kgraph<'a>(
    nodes: &mut TMap<'a>,
    edges: &mut TMap<'a>,
    new: Option<TKg<'a>>,
    aggregator: &Value,
) -> Result<(), MergeError> {
    // `message.get("knowledge_graph") or {"nodes": {}, "edges": {}}`
    let Some(new) = new.filter(|k| k.nonempty) else { return Ok(()) };
    let (Some(new_nodes), Some(new_edges)) = (new.nodes, new.edges) else {
        return err("knowledge graph without nodes or edges");
    };
    let agg_hash = canon::hash(&aggregator.to_string()).unwrap();
    for (k, mut v) in new_nodes {
        let Some(ex) = nodes.get_mut(&k) else {
            nodes.insert(k, v);
            continue;
        };
        let (Some(ex), Some(nv)) = (ex.obj(), v.obj()) else {
            return err("a node that isn't an object");
        };
        if let Some(name) = nv.get("name") {
            if name.truthy() {
                ex.set("name", name.clone());
            }
        }
        if let Some(cats) = nv.remove("categories") {
            if cats.truthy() {
                match ex.get_mut("categories") {
                    Some(ec) if ec.truthy() => {
                        // list(set(a) | set(b)), in a-then-b order
                        let (a, b) = (ec.value(), cats.value());
                        let mut seen: FxHashSet<&Value> = FxHashSet::default();
                        let all: Vec<Value> =
                            arr(Some(&a)).iter().chain(arr(Some(&b))).filter(|c| seen.insert(*c)).cloned().collect();
                        *ec = J::Val(Value::Array(all));
                    }
                    _ => ex.set("categories", cats),
                }
            }
        }
        if let Some(attrs) = nv.remove("attributes") {
            if attrs.truthy() {
                match ex.get_mut("attributes") {
                    Some(ea) if ea.truthy() => combine_unique(ea, attrs)?,
                    _ => ex.set("attributes", attrs),
                }
            }
        }
    }
    for (k, mut v) in new_edges {
        let Some(ex) = edges.get_mut(&k) else {
            let Some(o) = v.obj() else { return err("an edge that isn't an object") };
            if o.get("sources").is_some_and(J::truthy) && !is_support(o) {
                if let Some(list) = o.get_mut("sources").unwrap().list() {
                    if !contains_value(list, aggregator, agg_hash) {
                        list.push(J::Val(aggregator.clone()));
                    }
                }
            }
            edges.insert(k, v);
            continue;
        };
        let (Some(ex), Some(nv)) = (ex.obj(), v.obj()) else {
            return err("an edge that isn't an object");
        };
        for field in ["attributes", "sources"] {
            if let Some(list) = nv.remove(field) {
                if list.truthy() {
                    match ex.get_mut(field) {
                        Some(el) if el.truthy() => combine_unique(el, list)?,
                        _ => ex.set(field, list),
                    }
                }
            }
        }
    }
    Ok(())
}

fn merge_aux_graphs<'a>(merged: &mut TMap<'a>, src: Option<TMap<'a>>, warnings: &mut usize) {
    for (id, aux) in src.into_iter().flatten() {
        match merged.get_mut(&id) {
            None => {
                merged.insert(id, aux);
            }
            Some(ex) => {
                // Rare (ids are uuids): do it on Values.
                let mut m = Obj::new();
                m.insert("x".into(), ex.value());
                let mut src = Obj::new();
                src.insert("x".into(), aux.value());
                merge::merge_aux_graphs(&mut m, Some(Value::Object(src)), warnings);
                *ex = J::Val(m.remove("x").unwrap());
            }
        }
    }
}

// --- filter_kgraph_orphans on a callback ---------------------------------------------

#[derive(serde::Deserialize)]
struct EdgeLite<'a> {
    #[serde(borrow)]
    subject: Option<Cow<'a, str>>,
    #[serde(borrow)]
    object: Option<Cow<'a, str>>,
    #[serde(borrow)]
    attributes: Option<Vec<AttrLite<'a>>>,
}

#[derive(serde::Deserialize)]
struct AttrLite<'a> {
    #[serde(borrow)]
    attribute_type_id: Option<Cow<'a, str>>,
    #[serde(borrow)]
    value: Option<&'a RawValue>,
}

/// An edge's subject, object and support-graph ids.
fn edge_lite(j: &J) -> Option<(String, String, Vec<String>)> {
    let support = |attrs: &[Value]| -> Vec<String> {
        attrs
            .iter()
            .filter(|a| get(a, "attribute_type_id").and_then(|t| t.as_str()) == Some(SUPPORT_GRAPHS))
            .flat_map(|a| arr(get(a, "value")).iter().map(|v| v.as_str().unwrap_or("").to_string()))
            .collect()
    };
    match j {
        J::Raw(r) => {
            let e: EdgeLite = serde_json::from_str(r.get()).ok()?;
            let mut sup = Vec::new();
            for a in e.attributes.unwrap_or_default() {
                if a.attribute_type_id.as_deref() == Some(SUPPORT_GRAPHS) {
                    if let Some(v) = a.value {
                        let v: Value = serde_json::from_str(v.get()).ok()?;
                        sup.extend(arr(Some(&v)).iter().map(|x| x.as_str().unwrap_or("").to_string()));
                    }
                }
            }
            Some((e.subject?.into_owned(), e.object?.into_owned(), sup))
        }
        _ => {
            let v = j.view();
            let s = get(&v, "subject")?.as_str()?.to_string();
            let o = get(&v, "object")?.as_str()?.to_string();
            Some((s, o, support(arr(get(&v, "attributes")))))
        }
    }
}

fn aux_edges_of(j: &J) -> Vec<String> {
    let v = j.view();
    arr(get(&v, "edges")).iter().map(|x| x.as_str().unwrap_or("").to_string()).collect()
}

fn filter_orphans(results: &[Value], nodes: &mut TMap, edges: &mut TMap, aux: &mut Option<TMap>) {
    let empty = TMap::default();
    let aux_ro = aux.as_ref().unwrap_or(&empty);
    let mut keep_nodes: FxHashSet<String> = FxHashSet::default();
    let mut keep_edges: FxHashSet<String> = FxHashSet::default();
    let mut keep_aux: FxHashSet<String> = FxHashSet::default();
    let mut temp_edges: FxHashSet<&str> = FxHashSet::default();
    let mut temp_aux: FxHashSet<&str> = FxHashSet::default();
    fn ids(b: &Value) -> Vec<&str> {
        arr(get(b, "ids")).iter().filter_map(|v| v.as_str()).collect()
    }
    for r in results {
        if let Some(Value::Object(nb)) = get(r, "node_bindings") {
            for b in nb.values() {
                keep_nodes.extend(ids(b).into_iter().map(str::to_string));
            }
        }
        for a in arr(get(r, "analyses")) {
            if let Some(Value::Object(eb)) = get(a, "edge_bindings") {
                for b in eb.values() {
                    temp_edges.extend(ids(b));
                }
            }
            if let Some(Value::Object(pb)) = get(a, "path_bindings") {
                for b in pb.values() {
                    temp_aux.extend(ids(b));
                }
            }
            temp_aux.extend(arr(get(a, "support_graphs")).iter().filter_map(|v| v.as_str()));
        }
    }
    enum Item {
        Edge(String),
        Aux(String),
    }
    // Depth-first, as the recursive walk; an error stops that one walk.
    let mut walk = |start: Item, keep_nodes: &mut FxHashSet<String>| {
        let mut stack = vec![start];
        while let Some(item) = stack.pop() {
            match item {
                Item::Edge(e) => {
                    if !keep_edges.insert(e.clone()) {
                        continue;
                    }
                    let Some((s, o, sup)) = edges.get(e.as_str()).and_then(edge_lite) else { return };
                    keep_nodes.insert(s);
                    keep_nodes.insert(o);
                    if sup.iter().any(|a| !aux_ro.contains_key(a.as_str())) {
                        return;
                    }
                    stack.extend(sup.into_iter().rev().map(Item::Aux));
                }
                Item::Aux(a) => {
                    if !keep_aux.insert(a.clone()) {
                        continue;
                    }
                    let es = aux_ro.get(a.as_str()).map(aux_edges_of).unwrap_or_default();
                    if es.iter().any(|e| !edges.contains_key(e.as_str())) {
                        return;
                    }
                    stack.extend(es.into_iter().rev().map(Item::Edge));
                }
            }
        }
    };
    for e in temp_edges {
        walk(Item::Edge(e.to_string()), &mut keep_nodes);
    }
    for a in temp_aux {
        walk(Item::Aux(a.to_string()), &mut keep_nodes);
    }
    nodes.retain(|k, _| keep_nodes.contains(k.as_ref()));
    edges.retain(|k, _| keep_edges.contains(k.as_ref()));
    if let Some(m) = aux.as_mut() {
        m.retain(|k, _| keep_aux.contains(k.as_ref()));
        if m.is_empty() {
            *aux = None;
        }
    }
}

// --- merge_answer's view of the typed graph ---------------------------------------

struct TypedKg<'k, 'a> {
    edges: &'k mut TMap<'a>,
    aux: &'k mut TMap<'a>,
}

impl Kg for TypedKg<'_, '_> {
    fn edge_view(&self, id: &str) -> Option<Cow<'_, Value>> {
        self.edges.get(id).map(J::view)
    }
    fn aux_edge_ids(&self, id: &str) -> Vec<String> {
        self.aux.get(id).map(aux_edges_of).unwrap_or_default()
    }
    fn insert_aux(&mut self, id: String, aux: Value) {
        self.aux.insert(Cow::Owned(id), J::Val(aux));
    }
    fn insert_edge(&mut self, id: String, edge: Value) {
        self.edges.insert(Cow::Owned(id), J::Val(edge));
    }
    fn extend_support(&mut self, id: &str, aux_ids: &[Value]) {
        let edge = self.edges.get_mut(id).unwrap();
        let mut v = edge.value();
        let support = merge::support_attribute_mut(&mut v).unwrap();
        let mut value = arr(support.get("value")).to_vec();
        value.extend(aux_ids.iter().cloned());
        support.insert("value".into(), Value::Array(value));
        *edge = J::Val(v);
    }
}

// --- merge_pass ---------------------------------------------------------------------

pub struct TOut<'a> {
    query_graph: Value,
    nodes: TMap<'a>,
    edges: TMap<'a>,
    results: Vec<Value>,
    aux: TMap<'a>,
}

impl TOut<'_> {
    pub fn results_len(&self) -> usize {
        self.results.len()
    }
    pub fn edges_len(&self) -> usize {
        self.edges.len()
    }
}

fn results_of(doc_results: Option<Value>) -> Result<Vec<Value>, MergeError> {
    match doc_results {
        None | Some(Value::Null) => Ok(vec![]),
        Some(Value::Array(a)) => Ok(a),
        Some(_) => err("results is not a list"),
    }
}

pub fn merge_pass<'a>(
    target: &str,
    original_qg: &Value,
    acc: TDoc<'a>,
    callbacks: Vec<TDoc<'a>>,
    stats: &mut merge::PassStats,
) -> Result<TOut<'a>, MergeError> {
    let is_creative = get(original_qg, "edges").is_some();
    let Some(answer_node) = is_creative.then(|| get_answer_node(original_qg)).flatten() else {
        return err("not a creative query with one answer node");
    };
    let aggregator = serde_json::json!({
        "resource_id": format!("infores:shepherd-{target}"),
        "resource_role": "aggregator_knowledge_source",
        "upstream_resource_ids": ["infores:retriever"],
    });
    let mut t = std::time::Instant::now();
    let mut nodes = TMap::default();
    let mut edges = TMap::default();
    merge_kgraph(&mut nodes, &mut edges, acc.kg, &aggregator)?;
    t = stats.lap("merge_kgraph", t);
    let mut aux = TMap::default();
    merge_aux_graphs(&mut aux, acc.aux, &mut stats.aux_warnings);
    let mut lookup = results_of(acc.results)?;
    let mut creative = Vec::new();
    for cb in callbacks {
        let TDoc { query_graph, kg, results, aux: cb_aux } = cb;
        let mut results = results_of(results)?;
        let mut kg = kg.unwrap_or_default();
        let mut cb_aux = cb_aux;
        t = stats.lap("other", t);
        if drop_repeated_node_results(&mut results)? {
            if kg.nonempty {
                let (Some(n), Some(e)) = (kg.nodes.as_mut(), kg.edges.as_mut()) else {
                    return err("knowledge graph without nodes or edges");
                };
                filter_orphans(&results, n, e, &mut cb_aux);
            }
        }
        t = stats.lap("filter_repeated_nodes", t);
        let Some(qg_raw) = query_graph else { return err("callback without a query graph") };
        let qg: Value = serde_json::from_str(qg_raw.get()).map_err(|e| MergeError(e.to_string()))?;
        drop_promiscuous_results(&qg, &mut results);
        t = stats.lap("filter_promiscuous_results", t);
        merge_kgraph(&mut nodes, &mut edges, Some(kg), &aggregator)?;
        t = stats.lap("merge_kgraph", t);
        merge_aux_graphs(&mut aux, cb_aux, &mut stats.aux_warnings);
        if merge::queries_equivalent(&qg, original_qg)? {
            lookup.extend(results);
        } else {
            creative.extend(results);
        }
    }
    t = stats.lap("other", t);
    let results = merge_grouped(
        target,
        &mut TypedKg { edges: &mut edges, aux: &mut aux },
        original_qg,
        &answer_node,
        creative,
        lookup,
    )?;
    stats.lap("merge_results_by_node", t);
    Ok(TOut { query_graph: original_qg.clone(), nodes, edges, results, aux })
}

// --- prepare_stored_response, then write -------------------------------------------------

fn prune_edge(e: &mut J) {
    let Some(o) = e.obj() else { return };
    if o.get("qualifiers").is_some_and(|q| !q.truthy()) {
        o.remove("qualifiers");
    }
    if let Some(sources) = o.get_mut("sources") {
        if !(sources.raw_lacks("upstream_resource_ids") && sources.raw_lacks("source_record_urls")) {
            for s in sources.list().into_iter().flatten() {
                if s.raw_lacks("upstream_resource_ids") && s.raw_lacks("source_record_urls") {
                    continue;
                }
                let Some(so) = s.obj() else { continue };
                for k in ["upstream_resource_ids", "source_record_urls"] {
                    if so.get(k).is_some_and(|v| !v.truthy()) {
                        so.remove(k);
                    }
                }
            }
        }
    }
    if o.get("attributes").is_some_and(J::is_null) {
        o.remove("attributes");
    }
}

pub fn prepare(out: &mut TOut) {
    // query graph and results: small, Values; the Value port's pruning
    let mut msg = Obj::new();
    msg.insert("query_graph".into(), std::mem::take(&mut out.query_graph));
    msg.insert("results".into(), Value::Array(std::mem::take(&mut out.results)));
    let mut doc = Value::Object([("message".to_string(), Value::Object(msg))].into_iter().collect());
    merge::prepare_stored_response(&mut doc);
    let msg = doc["message"].as_object_mut().unwrap();
    out.query_graph = msg.remove("query_graph").unwrap_or(Value::Null);
    out.results = match msg.remove("results") {
        Some(Value::Array(r)) => r,
        _ => vec![],
    };
    for aux in out.aux.values_mut() {
        if !aux.raw_lacks("\"attributes\"") {
            if let Some(o) = aux.obj() {
                o.remove("attributes");
            }
        }
    }
    for e in out.edges.values_mut() {
        prune_edge(e);
    }
}

pub fn write(out: &TOut, buf: &mut Vec<u8>) {
    buf.extend_from_slice(b"{\"message\":{\"query_graph\":");
    serde_json::to_writer(&mut *buf, &out.query_graph).unwrap();
    buf.extend_from_slice(b",\"knowledge_graph\":{\"nodes\":");
    write_map(&out.nodes, buf);
    buf.extend_from_slice(b",\"edges\":");
    write_map(&out.edges, buf);
    buf.extend_from_slice(b"},\"results\":[");
    for (i, r) in out.results.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        serde_json::to_writer(&mut *buf, r).unwrap();
    }
    buf.push(b']');
    if !out.aux.is_empty() {
        buf.extend_from_slice(b",\"auxiliary_graphs\":");
        write_map(&out.aux, buf);
    }
    buf.extend_from_slice(b"}}");
}

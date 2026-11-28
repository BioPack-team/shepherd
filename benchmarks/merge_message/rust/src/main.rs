//! Rust runner for the merge_message benchmark: the same passes python_merge.py
//! runs, on the same workload, with the same phases timed.
//!
//!     merge_message_rs out/default --schedule 1,2,4,4 --repeat 3 \
//!         --out out/rust.json --save-message out/rust.final.json.zst
//!
//! Options: --threads N (zstd compression workers; 0 = single-threaded like
//! python-zstandard's default), --level N (zstd level, default 3 as Python).

mod canon;
mod merge;
mod typed;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

struct Args {
    workload: PathBuf,
    schedule: String,
    repeat: usize,
    out: Option<PathBuf>,
    save_message: Option<PathBuf>,
    threads: u32,
    level: i32,
    variant: String,
}

fn parse_args() -> Args {
    let mut a = std::env::args().skip(1);
    let mut args = Args {
        workload: PathBuf::new(),
        schedule: "1,2,4,4".into(),
        repeat: 3,
        out: None,
        save_message: None,
        threads: 0,
        level: 3,
        variant: "typed".into(),
    };
    while let Some(x) = a.next() {
        match x.as_str() {
            "--schedule" => args.schedule = a.next().unwrap(),
            "--repeat" => args.repeat = a.next().unwrap().parse().unwrap(),
            "--out" => args.out = Some(a.next().unwrap().into()),
            "--save-message" => args.save_message = Some(a.next().unwrap().into()),
            "--threads" => args.threads = a.next().unwrap().parse().unwrap(),
            "--level" => args.level = a.next().unwrap().parse().unwrap(),
            "--variant" => args.variant = a.next().unwrap(),
            _ if x.starts_with("--") => panic!("unknown option {x}"),
            _ => args.workload = x.into(),
        }
    }
    args
}

#[derive(Default, Clone)]
struct Phases(BTreeMap<&'static str, f64>);

impl Phases {
    fn add(&mut self, k: &'static str, since: Instant) -> Instant {
        let now = Instant::now();
        *self.0.entry(k).or_default() += (now - since).as_secs_f64();
        now
    }
}

fn decompress(blob: &[u8]) -> Vec<u8> {
    match zstd::zstd_safe::get_frame_content_size(blob) {
        Ok(Some(n)) => zstd::bulk::decompress(blob, n as usize).unwrap(),
        _ => zstd::stream::decode_all(blob).unwrap(),
    }
}

fn load(blob: &[u8], ph: &mut Phases) -> Value {
    let t = Instant::now();
    let raw = decompress(blob);
    let t = ph.add("decompress", t);
    let v: Value = serde_json::from_slice(&raw).unwrap();
    ph.add("parse", t);
    v
}

fn compress(raw: &[u8], level: i32, threads: u32) -> Vec<u8> {
    let mut c = zstd::bulk::Compressor::new(level).unwrap();
    c.include_contentsize(true).unwrap();
    if threads > 0 {
        c.multithread(threads).unwrap();
    }
    c.compress(raw).unwrap()
}

/// One pass on the typed variant: the output's serialised bytes, or the
/// reason it fell back.
fn typed_pass(
    blobs: &BTreeMap<String, Vec<u8>>,
    acc_blob: &[u8],
    batch: &[String],
    ph: &mut Phases,
) -> Result<(Vec<u8>, usize, usize), merge::MergeError> {
    let t = Instant::now();
    let acc_raw = decompress(acc_blob);
    let cb_raws: Vec<Vec<u8>> = batch.iter().map(|n| decompress(&blobs[n])).collect();
    let query_raw = decompress(&blobs["query"]);
    let t = ph.add("decompress", t);
    let text = |b: &[u8]| -> Result<String, merge::MergeError> {
        // one UTF-8 check, then parse from &str
        std::str::from_utf8(b).map(|_| ()).map_err(|e| merge::MergeError(e.to_string()))?;
        Ok(String::new())
    };
    text(&acc_raw)?;
    for r in &cb_raws {
        text(r)?;
    }
    // SAFETY: checked just above.
    fn s(b: &[u8]) -> &str {
        unsafe { std::str::from_utf8_unchecked(b) }
    }
    let query: Value = serde_json::from_slice(&query_raw).map_err(|e| merge::MergeError(e.to_string()))?;
    let acc = typed::parse(s(&acc_raw))?;
    let cbs = cb_raws.iter().map(|r| typed::parse(s(r))).collect::<Result<Vec<_>, _>>()?;
    let t = ph.add("parse", t);
    let mut stats = merge::PassStats { aux_warnings: 0, seconds: Default::default() };
    let qg = &query["message"]["query_graph"];
    let mut out = typed::merge_pass("aragorn", qg, acc, cbs, &mut stats)?;
    let t = ph.add("merge", t);
    for (k, v) in stats.seconds {
        *ph.0.entry(k).or_default() += v;
    }
    typed::prepare(&mut out);
    let t = ph.add("prepare", t);
    let mut buf = Vec::with_capacity(acc_raw.len() + cb_raws.iter().map(Vec::len).sum::<usize>());
    typed::write(&out, &mut buf);
    let (results, edges) = (out.results_len(), out.edges_len());
    ph.add("serialize", t);
    drop(out);
    Ok((buf, results, edges))
}

fn run_schedule(
    blobs: &BTreeMap<String, Vec<u8>>,
    names: &[String],
    schedule: &[usize],
    args: &Args,
    ph: &mut Phases,
) -> (Vec<u8>, Vec<Value>) {
    let mut acc_blob = blobs["response"].clone();
    let mut passes = Vec::new();
    let mut rest = names;
    for &size in schedule {
        let (batch, r) = rest.split_at(size);
        rest = r;
        let before = ph.clone();
        let t_pass = Instant::now();
        if args.variant == "typed" {
            match typed_pass(blobs, &acc_blob, batch, ph) {
                Ok((raw, results, edges)) => {
                    let t = Instant::now();
                    acc_blob = compress(&raw, args.level, args.threads);
                    ph.add("compress", t);
                    ph.add("total", t_pass);
                    let secs: BTreeMap<&str, f64> =
                        ph.0.iter().map(|(k, v)| (*k, v - before.0.get(k).copied().unwrap_or(0.0))).collect();
                    passes.push(json!({
                        "callbacks": size, "out_bytes": raw.len(), "results": results, "edges": edges,
                        "seconds": secs, "variant": "typed",
                    }));
                    continue;
                }
                Err(e) => {
                    eprintln!("typed pass fell back to the Value port: {e}");
                    *ph = before.clone();
                    *ph.0.entry("fallbacks").or_default() += 1.0;
                }
            }
        }
        let query = load(&blobs["query"], ph);
        let acc = load(&acc_blob, ph);
        let qg = query["message"]["query_graph"].clone();
        let mut callbacks = Vec::with_capacity(size);
        for name in batch {
            let cb = load(&blobs[name], ph);
            let (cb, _logs) = merge::prepare_callback(cb).unwrap();
            callbacks.push(cb);
        }
        let t = Instant::now();
        let (mut acc, stats) = merge::merge_pass("aragorn", &qg, acc, callbacks).unwrap();
        let t = ph.add("merge", t);
        for (k, v) in stats.seconds {
            *ph.0.entry(k).or_default() += v;
        }
        merge::prepare_stored_response(&mut acc);
        let t = ph.add("prepare", t);
        let raw = serde_json::to_vec(&acc).unwrap();
        let t = ph.add("serialize", t);
        acc_blob = compress(&raw, args.level, args.threads);
        ph.add("compress", t);
        ph.add("total", t_pass);
        let m = &acc["message"];
        let secs: BTreeMap<&str, f64> = ph.0.iter().map(|(k, v)| (*k, v - before.0.get(k).copied().unwrap_or(0.0))).collect();
        passes.push(json!({
            "callbacks": size,
            "out_bytes": raw.len(),
            "results": m["results"].as_array().map(|a| a.len()).unwrap_or(0),
            "edges": m["knowledge_graph"]["edges"].as_object().map(|a| a.len()).unwrap_or(0),
            "seconds": secs,
        }));
        // Free the pass's values outside the timed phases (Python's are freed
        // by refcounting as it goes; this keeps the comparison about work).
        drop(acc);
    }
    (acc_blob, passes)
}

/// VmRSS (now) or VmHWM (peak) of this process, in MB.
fn rss_mb(field: &str) -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with(&format!("{field}:")))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<f64>().ok())
        })
        .map(|kb| kb / 1024.0)
        .unwrap_or(f64::NAN)
}

fn median(mut xs: Vec<f64>) -> f64 {
    xs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = xs.len();
    if n % 2 == 1 { xs[n / 2] } else { (xs[n / 2 - 1] + xs[n / 2]) / 2.0 }
}

fn main() {
    let args = parse_args();
    let read = |p: &Path| std::fs::read(p).unwrap_or_else(|e| panic!("{}: {e}", p.display()));
    let mut blobs = BTreeMap::new();
    blobs.insert("query".to_string(), read(&args.workload.join("query.json.zst")));
    blobs.insert("response".to_string(), read(&args.workload.join("response.json.zst")));
    let mut names: Vec<String> = std::fs::read_dir(&args.workload)
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| n.starts_with("cb_") && n.ends_with(".json.zst"))
        .collect();
    names.sort();
    for n in &names {
        blobs.insert(n.clone(), read(&args.workload.join(n)));
    }
    let schedule: Vec<usize> = match args.schedule.as_str() {
        "all" => vec![names.len()],
        "each" => vec![1; names.len()],
        s => s.split(',').map(|x| x.parse().unwrap()).collect(),
    };
    assert_eq!(schedule.iter().sum::<usize>(), names.len(), "schedule must fold every callback");

    let base_rss = rss_mb("VmRSS");
    let mut runs: Vec<Phases> = Vec::new();
    let mut last = None;
    for _ in 0..args.repeat {
        let mut ph = Phases::default();
        last = Some(run_schedule(&blobs, &names, &schedule, &args, &mut ph));
        runs.push(ph);
    }
    let (final_blob, passes) = last.unwrap();
    let keys: Vec<&str> = runs[0].0.keys().copied().collect();
    let med: BTreeMap<&str, f64> = keys.iter().map(|k| (*k, median(runs.iter().map(|r| r.0[k]).collect()))).collect();
    let sub = ["merge_kgraph", "filter_repeated_nodes", "filter_promiscuous_results", "merge_results_by_node", "drop_callback", "other"];
    for k in ["decompress", "parse", "merge", "merge_kgraph", "filter_repeated_nodes", "filter_promiscuous_results", "merge_results_by_node", "drop_callback", "other", "prepare", "serialize", "compress", "total", "fallbacks"] {
        if let Some(v) = med.get(k) {
            let indent = if sub.contains(&k) { "    " } else { "" };
            println!("{indent}{k:<28}{:9.1} ms", v * 1000.0);
        }
    }
    println!("{:<28}{:9.0} MB (before merging: {:.0} MB)", "peak RSS", rss_mb("VmHWM"), base_rss);
    if let Some(out) = &args.out {
        let report = json!({
            "impl": format!("rust-{}{}", args.variant, if args.threads > 0 { format!("-zstd{}t", args.threads) } else { String::new() }),
            "workload": args.workload.display().to_string(),
            "schedule": schedule,
            "repeat": args.repeat,
            "seconds": med,
            "passes": passes,
            "base_rss_mb": base_rss,
            "peak_rss_mb": rss_mb("VmHWM"),
        });
        std::fs::write(out, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    }
    if let Some(p) = &args.save_message {
        std::fs::write(p, &final_blob).unwrap();
    }
}

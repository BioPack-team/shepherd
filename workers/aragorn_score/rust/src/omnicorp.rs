//! Omnicorp literature counts, read while scoring (PROTOTYPE).
//!
//! `aragorn.omnicorp` adds a co-occurrence edge for every pair of an
//! analysis's nodes that share publications, and the scorer then turns each
//! of those edges into one admittance. Here the scorer reads the counts
//! itself and adds the admittances, so the edges only have to be written for
//! the results that are kept.
//!
//! The stores are `aragorn.omnicorp`'s: the curies LMDB (CURIE -> JSON
//! `{"pmc", "index"}`) and the shared-counts CSR file, whose layout is
//! described in `shepherd_utils/omnicorp_csr.py`.

use std::fs::File;
use std::path::Path;
use std::sync::{Arc, Mutex};

use heed::types::Bytes;
use heed::{Database, Env, EnvFlags, EnvOpenOptions};
use memmap2::Mmap;
use serde::Deserialize;

type R<T> = Result<T, String>;

const MAGIC: &[u8] = b"OMNICSR1";
const HEADER_SIZE: usize = 4096;
const PAGE: usize = 4096;

#[derive(Deserialize, Clone, Copy)]
pub struct Curie {
    pub pmc: f64,
    pub index: u32,
}

pub struct Store {
    env: Env,
    curies: Database<Bytes, Bytes>,
    csr: Mmap,
    num_rows: usize,
    num_pairs: usize,
    records_at: usize,
}

static OPEN: Mutex<Option<(String, String, Arc<Store>)>> = Mutex::new(None);

/// The store at these paths, opened once per process.
pub fn open(curies: &str, csr: &str) -> R<Arc<Store>> {
    let mut slot = OPEN.lock().map_err(|e| e.to_string())?;
    if let Some((a, b, store)) = &*slot {
        if a == curies && b == csr {
            return Ok(store.clone());
        }
    }
    let store = Arc::new(Store::open(curies, csr)?);
    *slot = Some((curies.into(), csr.into(), store.clone()));
    Ok(store)
}

impl Store {
    fn open(curies: &str, csr: &str) -> R<Store> {
        let size = std::fs::metadata(curies)
            .map_err(|e| format!("{curies}: {e}"))?
            .len() as usize;
        let mut options = EnvOpenOptions::new();
        options.map_size(size.next_multiple_of(PAGE));
        // As the Python worker opens it: one file, read-only, no lock file,
        // and no read-ahead for random reads.
        // SAFETY: a static dataset nothing writes to while it is open.
        let env = unsafe {
            options.flags(
                EnvFlags::NO_SUB_DIR
                    | EnvFlags::READ_ONLY
                    | EnvFlags::NO_LOCK
                    | EnvFlags::NO_READ_AHEAD,
            );
            options.open(Path::new(curies))
        }
        .map_err(|e| format!("{curies}: {e}"))?;
        let txn = env.read_txn().map_err(|e| e.to_string())?;
        let db = env
            .open_database::<Bytes, Bytes>(&txn, None)
            .map_err(|e| e.to_string())?
            .ok_or("the curies LMDB has no default database")?;
        txn.commit().map_err(|e| e.to_string())?;

        let file = File::open(csr).map_err(|e| format!("{csr}: {e}"))?;
        // SAFETY: as above.
        let map = unsafe { Mmap::map(&file) }.map_err(|e| format!("{csr}: {e}"))?;
        if map.len() < HEADER_SIZE || &map[..8] != MAGIC {
            return Err(format!("{csr} is not an omnicorp shared-counts CSR file"));
        }
        let word = |at: usize| u64::from_le_bytes(map[at..at + 8].try_into().unwrap()) as usize;
        let (num_rows, num_pairs) = (word(8), word(16));
        let records_at = (HEADER_SIZE + (num_rows + 1) * 8).next_multiple_of(PAGE);
        if map.len() != records_at + num_pairs * 8 {
            return Err(format!("{csr} is not the size its header describes"));
        }
        Ok(Store {
            env,
            curies: db,
            csr: map,
            num_rows,
            num_pairs,
            records_at,
        })
    }

    /// Each CURIE's omnicorp record, None where it has none.
    pub fn curies(&self, names: &[&str]) -> R<Vec<Option<Curie>>> {
        let txn = self.env.read_txn().map_err(|e| e.to_string())?;
        // In key order, so neighbouring lookups land on neighbouring pages.
        let mut order: Vec<usize> = (0..names.len()).collect();
        order.sort_unstable_by_key(|&i| names[i]);
        let mut out = vec![None; names.len()];
        for i in order {
            // LMDB refuses an empty key, or one over 511 bytes.
            if names[i].is_empty() || names[i].len() > 511 {
                continue;
            }
            if let Some(raw) = self
                .curies
                .get(&txn, names[i].as_bytes())
                .map_err(|e| e.to_string())?
            {
                out[i] = Some(
                    serde_json::from_slice(raw)
                        .map_err(|e| format!("curies LMDB value of {}: {e}", names[i]))?,
                );
            }
        }
        Ok(out)
    }

    fn words(&self, at: usize, n: usize) -> &[u64] {
        // SAFETY: page-aligned offsets into the map, bounds checked by the
        // slice; the file is little-endian, as is every platform we build for.
        let bytes = &self.csr[at..at + n * 8];
        unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const u64, n) }
    }

    /// The pairs whose lower index is `low`, as `(higher << 32) | count`,
    /// ascending.
    pub fn row(&self, low: u32) -> &[u64] {
        if low as usize >= self.num_rows {
            return &[];
        }
        let ends = self.words(HEADER_SIZE + low as usize * 8, 2);
        let (start, end) = (ends[0] as usize, ends[1] as usize);
        if start > end || end > self.num_pairs {
            return &[];
        }
        self.words(self.records_at + start * 8, end - start)
    }
}

/// The count in `row` for `high`, 0 if it isn't there. `row` is advanced past
/// what was searched: look higher indices up in ascending order.
pub fn take_count(row: &mut &[u64], high: u32) -> u32 {
    let at = row.partition_point(|&r| r < (high as u64) << 32);
    *row = &row[at..];
    match row.first() {
        Some(&r) if (r >> 32) as u32 == high => r as u32,
        _ => 0,
    }
}

//! Migrate a shared datastore into per-database stores, prove nothing was lost,
//! and compare what sizing a database costs under each layout.
//!
//! The migration is the one proposed for existing data: a database's keys are one
//! contiguous run, so each run is copied into a store of its own and verified
//! before anything is dropped. Nothing here deletes from the source — the source
//! datastore is opened read-only — so a run is repeatable and cannot lose data.
//!
//! ```text
//! partition-bench <source-datastore> <destination-dir> [--granularity db|ns]
//! ```
//!
//! Reports, for both layouts:
//!   * the size of every store, and what sizing one costs
//!   * the same figures `INFO FOR DB USAGE` / `INFO FOR NS USAGE` would answer with
//!   * whether the migrated stores hold exactly the keys the source held

use std::collections::BTreeMap;
use std::time::Instant;

use surrealdb_kvs::{Key, KeyRange, TransactionBuilder, TransactionType};
use surrealdb_kvs_partitioned::route::{Granularity, Route, namespace_dir, route, store_dir};
use surrealdb_kvs_surrealkv::{Datastore, SurrealKvConfig};

/// The entries of one store, held while they are written to it.
type Entries = Vec<(Vec<u8>, Vec<u8>)>;

/// Keys read per scan. Bounded so a large datastore is walked in pages rather
/// than held whole.
const PAGE: u32 = 10_000;

/// What one store holds.
#[derive(Default, Clone, Copy)]
struct Holding {
	keys: u64,
	bytes: u64,
}

fn human(b: u64) -> String {
	const U: [(&str, f64); 4] =
		[("GB", 1073741824.0), ("MB", 1048576.0), ("KB", 1024.0), ("B", 1.0)];
	for (s, d) in U {
		if b as f64 >= d {
			return format!("{:.2}{s}", b as f64 / d);
		}
	}
	format!("{b}B")
}

/// Total bytes of the files beneath `dir` — what `du` reports, and what sizing a
/// store costs under the partitioned layout.
fn dir_bytes(dir: &std::path::Path) -> std::io::Result<u64> {
	let mut total = 0;
	let mut stack = vec![dir.to_path_buf()];
	while let Some(d) = stack.pop() {
		let rd = match std::fs::read_dir(&d) {
			Ok(rd) => rd,
			Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
			Err(e) => return Err(e),
		};
		for entry in rd {
			let entry = entry?;
			let ft = entry.file_type()?;
			if ft.is_dir() {
				stack.push(entry.path());
			} else {
				total += entry.metadata()?.len();
			}
		}
	}
	Ok(total)
}

/// Every key and value in `src`, walked in pages.
async fn walk(
	src: &dyn TransactionBuilder,
	mut visit: impl FnMut(Vec<u8>, Vec<u8>),
) -> Result<(), Box<dyn std::error::Error>> {
	let (tx, _) = src.new_transaction(TransactionType::Read).await?;
	let mut start = Key::from(vec![0u8]);
	// The end bound is a key no real key reaches, so one range covers the keyspace.
	let end = Key::from(vec![0xffu8; 32]);
	loop {
		let rng = KeyRange {
			start: start.clone(),
			end: end.clone(),
		};
		let res = tx.scan(rng, PAGE, 0, None).await?;
		if res.values.is_empty() {
			break;
		}
		let last = res.values.last().expect("non-empty").0.clone();
		for (k, v) in res.values {
			visit(k, v);
		}
		start = Key::from(last).next();
	}
	tx.cancel().await?;
	Ok(())
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	let args: Vec<String> = std::env::args().collect();
	if args.len() < 3 {
		eprintln!(
			"usage: partition-bench <source-datastore> <destination-dir> [--granularity db|ns]"
		);
		std::process::exit(2);
	}
	let src_path = args[1].clone();
	let dst_root = std::path::PathBuf::from(&args[2]);
	let granularity = match args.iter().position(|a| a == "--granularity") {
		Some(i) => match args.get(i + 1).map(String::as_str) {
			Some("ns") => Granularity::Namespace,
			Some("db") | None => Granularity::Database,
			Some(other) => {
				eprintln!("unknown granularity {other}; use db or ns");
				std::process::exit(2);
			}
		},
		None => Granularity::Database,
	};

	println!("source       {src_path}");
	println!("destination  {}", dst_root.display());
	println!("granularity  {granularity:?}\n");

	// ---- 1. read the source, grouping its keys by the store each belongs to ----
	let cfg = SurrealKvConfig::default();
	let src = Datastore::new(&src_path, cfg.clone()).await?;

	let t0 = Instant::now();
	let mut groups: BTreeMap<Route, Entries> = BTreeMap::new();
	let mut source_total = Holding::default();
	walk(&src, |k, v| {
		source_total.keys += 1;
		source_total.bytes += (k.len() + v.len()) as u64;
		groups.entry(route(&k, granularity)).or_default().push((k, v));
	})
	.await?;
	let read_secs = t0.elapsed().as_secs_f64();
	println!(
		"read {} keys / {} from the shared store in {read_secs:.2}s  ({:.1} MB/s)",
		source_total.keys,
		human(source_total.bytes),
		source_total.bytes as f64 / 1048576.0 / read_secs.max(1e-9)
	);
	println!("  -> that walk IS what sizing costs today: every byte is read\n");

	// ---- 2. write each group into a store of its own: the migration ----
	let t1 = Instant::now();
	let mut written: BTreeMap<Route, Holding> = BTreeMap::new();
	for (r, entries) in &groups {
		let dir = dst_root.join(store_dir(*r));
		std::fs::create_dir_all(&dir)?;
		let ds = Datastore::new(dir.to_str().expect("utf-8 path"), cfg.clone()).await?;
		// One transaction per page, so a store far larger than memory still migrates.
		for chunk in entries.chunks(PAGE as usize) {
			let (tx, _) = ds.new_transaction(TransactionType::Write).await?;
			for (k, v) in chunk {
				tx.set(Key::from(k.clone()), v.clone()).await?;
			}
			tx.commit().await?;
		}
		let mut h = Holding::default();
		for (k, v) in entries {
			h.keys += 1;
			h.bytes += (k.len() + v.len()) as u64;
		}
		written.insert(*r, h);
		ds.shutdown().await?;
	}
	println!("migrated into {} stores in {:.2}s\n", groups.len(), t1.elapsed().as_secs_f64());

	// ---- 3. verify: the migrated stores must hold exactly the source's keys ----
	let mut verified = Holding::default();
	let mut mismatches = 0usize;
	for (r, expect) in &written {
		let dir = dst_root.join(store_dir(*r));
		let ds = Datastore::new(dir.to_str().expect("utf-8 path"), cfg.clone()).await?;
		let mut got = Holding::default();
		let mut stray = 0usize;
		walk(&ds, |k, v| {
			got.keys += 1;
			got.bytes += (k.len() + v.len()) as u64;
			if route(&k, granularity) != *r {
				stray += 1;
			}
		})
		.await?;
		if got.keys != expect.keys || got.bytes != expect.bytes || stray != 0 {
			println!(
				"  MISMATCH {:<26} expected {} keys/{}, found {} keys/{}, {stray} stray",
				store_dir(*r),
				expect.keys,
				human(expect.bytes),
				got.keys,
				human(got.bytes)
			);
			mismatches += 1;
		}
		verified.keys += got.keys;
		verified.bytes += got.bytes;
		ds.shutdown().await?;
	}
	println!("VERIFY");
	println!("  source      {:>10} keys  {:>10}", source_total.keys, human(source_total.bytes));
	println!("  migrated    {:>10} keys  {:>10}", verified.keys, human(verified.bytes));
	let lossless = verified.keys == source_total.keys && verified.bytes == source_total.bytes;
	println!(
		"  {}  {} mismatched store(s)\n",
		if lossless && mismatches == 0 {
			"LOSSLESS — every key accounted for, none in the wrong store"
		} else {
			"FAILED"
		},
		mismatches
	);

	// ---- 4. compare what sizing costs under each layout ----
	println!("SIZE PER STORE  (what INFO FOR DB USAGE would answer)");
	println!("  {:<28}{:>12}{:>12}{:>11}", "STORE", "LOGICAL", "ON DISK", "READ");
	let mut fs_total = 0u64;
	let mut fs_secs = 0f64;
	for (r, h) in &written {
		let dir = dst_root.join(store_dir(*r));
		let t = Instant::now();
		let on_disk = dir_bytes(&dir)?;
		let el = t.elapsed().as_secs_f64();
		fs_total += on_disk;
		fs_secs += el;
		println!(
			"  {:<28}{:>12}{:>12}{:>9.3}ms",
			store_dir(*r),
			human(h.bytes),
			human(on_disk),
			el * 1000.0
		);
	}
	println!(
		"  {:<28}{:>12}{:>12}{:>9.3}ms",
		"ALL STORES",
		human(verified.bytes),
		human(fs_total),
		fs_secs * 1000.0
	);

	// Namespace rollup: one directory walk per namespace, which the nesting gives.
	if granularity == Granularity::Database {
		println!("\nNAMESPACE ROLLUP  (what INFO FOR NS USAGE would answer)");
		let mut nss: BTreeMap<u32, ()> = BTreeMap::new();
		for r in written.keys() {
			if let Route::Database(ns, _) = r {
				nss.insert(*ns, ());
			}
		}
		println!("  {:<28}{:>12}{:>11}", "NAMESPACE", "ON DISK", "READ");
		for ns in nss.keys() {
			let dir = dst_root.join(namespace_dir(*ns));
			let t = Instant::now();
			let b = dir_bytes(&dir)?;
			println!(
				"  {:<28}{:>12}{:>9.3}ms",
				format!("ns/{ns:08}"),
				human(b),
				t.elapsed().as_secs_f64() * 1000.0
			);
		}
	}

	println!("\nVERDICT");
	println!(
		"  sizing every store, shared layout  {read_secs:>9.3}s   (read {} )",
		human(source_total.bytes)
	);
	println!("  sizing every store, partitioned    {:>9.3}s   (read file metadata)", fs_secs);
	if fs_secs > 0.0 {
		println!("  speed-up                           {:>9.0}x", read_secs / fs_secs);
	}

	src.shutdown().await?;
	if !(lossless && mismatches == 0) {
		std::process::exit(1);
	}
	Ok(())
}

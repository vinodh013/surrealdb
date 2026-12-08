//! The routing transaction against a real storage engine.
//!
//! These open actual stores on disk, so they exercise the paths a server would:
//! lazy opening, reads that span stores, writes confined to one, and a range read
//! merged across several.

use std::sync::Arc;

use surrealdb_kvs::api::Transactable;
use surrealdb_kvs::{Key, KeyRange, TransactionType};
use surrealdb_kvs_partitioned::route::{Granularity, Route, prefix_of};
use surrealdb_kvs_partitioned::{PartitionedTransaction, Stores};
use surrealdb_kvs_surrealkv::SurrealKvConfig;

/// A scratch datastore directory, removed when the test ends.
struct Scratch(std::path::PathBuf);

impl Scratch {
	fn new(name: &str) -> Self {
		let p = std::env::temp_dir().join(format!(
			"kvsp-{name}-{}-{:?}",
			std::process::id(),
			std::thread::current().id()
		));
		let _ = std::fs::remove_dir_all(&p);
		Scratch(p)
	}
}

impl Drop for Scratch {
	fn drop(&mut self) {
		let _ = std::fs::remove_dir_all(&self.0);
	}
}

async fn stores(dir: &Scratch) -> Arc<Stores> {
	Stores::open(&dir.0, SurrealKvConfig::default(), Granularity::Database)
		.await
		.expect("open stores")
}

fn db_key(ns: u32, db: u32, rest: &[u8]) -> Key<'static> {
	let mut k = prefix_of(Route::Database(ns, db));
	k.extend_from_slice(rest);
	Key::from(k)
}

#[tokio::test]
async fn a_write_and_read_round_trip_through_the_right_store() {
	let dir = Scratch::new("roundtrip");
	let s = stores(&dir).await;

	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Write);
	tx.set(db_key(1, 0, b"*t\x00*a"), b"alpha".to_vec()).await.expect("set");
	tx.commit().await.expect("commit");

	// The value must come back, and the store that holds it must be the one the
	// key names — checked by reading the database's own directory.
	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Read);
	let got = tx.get(db_key(1, 0, b"*t\x00*a"), None).await.expect("get");
	assert_eq!(got.as_deref(), Some(&b"alpha"[..]));
	tx.cancel().await.expect("cancel");

	assert!(s.path_of(Route::Database(1, 0)).join("sstables").is_dir());
	assert!(
		!s.path_of(Route::Database(9, 9)).exists(),
		"an untouched database must not have a store"
	);
}

#[tokio::test]
async fn writing_to_two_stores_is_refused_rather_than_committed() {
	let dir = Scratch::new("confine");
	let s = stores(&dir).await;

	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Write);
	tx.set(db_key(1, 0, b"*t\x00*a"), b"first".to_vec()).await.expect("first write");
	// A second store in the same transaction cannot be committed atomically, so
	// the layout refuses it.
	let err = tx
		.set(db_key(2, 0, b"*t\x00*b"), b"second".to_vec())
		.await
		.expect_err("a second store must be refused");
	let msg = err.to_string();
	assert!(msg.contains("only write to one store"), "unexpected error: {msg}");
	tx.cancel().await.expect("cancel");

	// And nothing from the refused transaction survives.
	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Read);
	assert!(tx.get(db_key(1, 0, b"*t\x00*a"), None).await.expect("get").is_none());
	assert!(tx.get(db_key(2, 0, b"*t\x00*b"), None).await.expect("get").is_none());
	tx.cancel().await.expect("cancel");
}

#[tokio::test]
async fn a_transaction_may_read_the_catalog_and_a_database_then_write_one() {
	let dir = Scratch::new("readspan");
	let s = stores(&dir).await;

	// Seed a catalog key and a database key, each in its own transaction.
	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Write);
	tx.set(Key::from(b"/!nsacme\x00".to_vec()), b"nsdef".to_vec()).await.expect("set ns");
	tx.commit().await.expect("commit ns");
	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Write);
	tx.set(db_key(1, 0, b"*t\x00*a"), b"row".to_vec()).await.expect("set row");
	tx.commit().await.expect("commit row");

	// One transaction reads both stores — which is allowed — and writes one.
	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Write);
	assert_eq!(
		tx.get(Key::from(b"/!nsacme\x00".to_vec()), None).await.expect("read ns").as_deref(),
		Some(&b"nsdef"[..]),
		"reading the catalog must be allowed"
	);
	assert_eq!(
		tx.get(db_key(1, 0, b"*t\x00*a"), None).await.expect("read row").as_deref(),
		Some(&b"row"[..]),
		"reading a database in the same transaction must be allowed"
	);
	tx.set(db_key(1, 0, b"*t\x00*b"), b"second".to_vec()).await.expect("write one store");
	tx.commit().await.expect("commit");

	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Read);
	assert_eq!(
		tx.get(db_key(1, 0, b"*t\x00*b"), None).await.expect("get").as_deref(),
		Some(&b"second"[..])
	);
	tx.cancel().await.expect("cancel");
}

#[tokio::test]
async fn a_range_read_merges_across_stores_in_key_order() {
	let dir = Scratch::new("merge");
	let s = stores(&dir).await;

	// Three databases of one namespace, each written in its own transaction
	// because writes are confined to one store.
	for db in 0u32..3 {
		let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Write);
		for i in 0u8..4 {
			tx.set(db_key(1, db, &[b'*', b't', 0, b'*', i]), vec![db as u8, i]).await.expect("set");
		}
		tx.commit().await.expect("commit");
	}

	// A range over the whole namespace spans all three stores.
	let mut start = prefix_of(Route::Database(1, 0));
	start.truncate(6); // /*{ns}
	let mut end = start.clone();
	end.push(0xff);
	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Read);
	let res = tx
		.scan(
			KeyRange {
				start: Key::from(start),
				end: Key::from(end),
			},
			100,
			0,
			None,
		)
		.await
		.expect("scan");
	tx.cancel().await.expect("cancel");

	assert_eq!(res.values.len(), 12, "every database's rows must appear");
	let keys: Vec<Vec<u8>> = res.values.iter().map(|(k, _)| k.clone()).collect();
	let mut sorted = keys.clone();
	sorted.sort();
	assert_eq!(keys, sorted, "a merged range must come back in key order");
	// And the databases must interleave in id order, not arrive store by store.
	let dbs: Vec<u8> = res.values.iter().map(|(_, v)| v[0]).collect();
	assert_eq!(dbs, vec![0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2]);
}

#[tokio::test]
async fn limit_and_skip_apply_to_the_merged_order_not_per_store() {
	let dir = Scratch::new("limits");
	let s = stores(&dir).await;
	for db in 0u32..3 {
		let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Write);
		for i in 0u8..4 {
			tx.set(db_key(1, db, &[b'*', b't', 0, b'*', i]), vec![db as u8, i]).await.expect("set");
		}
		tx.commit().await.expect("commit");
	}
	let mut start = prefix_of(Route::Database(1, 0));
	start.truncate(6);
	let mut end = start.clone();
	end.push(0xff);
	let rng = || KeyRange {
		start: Key::from(start.clone()),
		end: Key::from(end.clone()),
	};

	let tx = PartitionedTransaction::new(Arc::clone(&s), TransactionType::Read);
	let first = tx.scan(rng(), 5, 0, None).await.expect("scan");
	let next = tx.scan(rng(), 5, 5, None).await.expect("scan skipped");
	tx.cancel().await.expect("cancel");

	assert_eq!(first.values.len(), 5);
	assert_eq!(next.values.len(), 5);
	// Skipping five of the merged order must resume exactly where the first ended.
	assert!(first.values.last().expect("last").0 < next.values[0].0);
	// Five taken across three stores must cross a store boundary.
	let seen: Vec<u8> = first.values.iter().map(|(_, v)| v[0]).collect();
	assert_eq!(seen, vec![0, 0, 0, 0, 1], "the limit applies after merging");
}

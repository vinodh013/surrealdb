//! The `partitioned://` connection path, through the dispatch the server uses.
//!
//! Goes through `surrealdb-kvs-any` rather than constructing the datastore
//! directly, so the scheme, its query parameters and path validation are all
//! covered — which is what a server start actually exercises.

#![allow(clippy::unwrap_used)]

use surrealdb_cnf::ConfigMap;
use surrealdb_kvs::{Key, TransactionType};
use surrealdb_kvs_any::Backends;
use surrealdb_kvs_partitioned::route::{Route, prefix_of};
use tokio_util::sync::CancellationToken;

async fn open(path: &str) -> Box<dyn surrealdb_kvs::TransactionBuilder> {
	Backends::community()
		.new_transaction_builder(path, CancellationToken::new(), ConfigMap::empty())
		.await
		.unwrap()
}

/// Bytes of every file beneath `dir`, as `du` counts them.
fn dir_bytes(dir: &std::path::Path) -> u64 {
	let mut total = 0;
	let mut stack = vec![dir.to_path_buf()];
	while let Some(d) = stack.pop() {
		let Ok(rd) = std::fs::read_dir(&d) else {
			continue;
		};
		for e in rd.flatten() {
			match e.file_type() {
				Ok(t) if t.is_dir() => stack.push(e.path()),
				Ok(_) => total += e.metadata().map(|m| m.len()).unwrap_or(0),
				Err(_) => {}
			}
		}
	}
	total
}

fn db_key(ns: u32, db: u32, rest: &[u8]) -> Key<'static> {
	let mut k = prefix_of(Route::Database(ns, db));
	k.extend_from_slice(rest);
	Key::from(k)
}

#[tokio::test]
async fn the_scheme_is_valid_and_opens_a_datastore() {
	let dir = temp_dir::TempDir::new().unwrap();
	let path = format!("partitioned://{}", dir.path().to_string_lossy());
	assert!(Backends::community().path_valid(&path).is_ok(), "scheme must validate");

	let ds = open(&path).await;
	assert_eq!(ds.name(), "partitioned");

	// A write through the connection lands in the database's own directory.
	let tx = ds.new_transaction(TransactionType::Write).await.unwrap().0;
	tx.set(db_key(1, 0, b"*t\x00*a"), b"alpha".to_vec()).await.unwrap();
	tx.commit().await.unwrap();

	let store = dir.path().join("ns/00000001/db/00000000");
	assert!(store.join("sstables").is_dir(), "the database has its own store at {store:?}");

	// Its size is the whole store directory. A just-committed write still sits in
	// the write-ahead log and has not been flushed into an sstable, so counting
	// only `sstables/` would report a database as empty right after it was
	// written to.
	assert!(dir_bytes(&store) > 0, "the store holds bytes a filesystem read can see");
	assert!(
		dir_bytes(&store.join("sstables")) < dir_bytes(&store),
		"the store is more than its sstables"
	);
	ds.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_query_parameter_selects_the_namespace_granularity() {
	let dir = temp_dir::TempDir::new().unwrap();
	let path = format!("partitioned://{}?granularity=namespace", dir.path().to_string_lossy());
	let ds = open(&path).await;

	let tx = ds.new_transaction(TransactionType::Write).await.unwrap().0;
	tx.set(db_key(2, 5, b"*t\x00*a"), b"alpha".to_vec()).await.unwrap();
	tx.commit().await.unwrap();

	// One store for the namespace, not one per database.
	assert!(dir.path().join("ns/00000002/sstables").is_dir(), "namespace store expected");
	assert!(
		!dir.path().join("ns/00000002/db").exists(),
		"no per-database store at namespace granularity"
	);
	ds.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_datastore_reopens_with_the_layout_it_was_created_with() {
	let dir = temp_dir::TempDir::new().unwrap();
	let path = format!("partitioned://{}", dir.path().to_string_lossy());

	let ds = open(&path).await;
	let tx = ds.new_transaction(TransactionType::Write).await.unwrap().0;
	tx.set(db_key(3, 1, b"*t\x00*a"), b"persisted".to_vec()).await.unwrap();
	tx.commit().await.unwrap();
	ds.shutdown().await.unwrap();

	// Reopening finds the store already on disk and reads back through it.
	let ds = open(&path).await;
	let tx = ds.new_transaction(TransactionType::Read).await.unwrap().0;
	let got = tx.get(db_key(3, 1, b"*t\x00*a"), None).await.unwrap();
	assert_eq!(got.as_deref(), Some(&b"persisted"[..]));
	tx.cancel().await.unwrap();
	ds.shutdown().await.unwrap();
}

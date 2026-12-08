//! The set of stores a partitioned datastore is made of, opened on demand.
//!
//! A store is one storage engine instance in its own directory. The catalog
//! store is always present; a database's store is opened the first time a key
//! belonging to it is touched, and the directories that already exist are
//! discovered when the datastore is opened so a scan can reach a database no
//! transaction has asked for yet.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use surrealdb_kvs::api::Transactable;
use surrealdb_kvs::err::{Error, Result};
use surrealdb_kvs::{TransactionBuilder, TransactionType};
use surrealdb_kvs_surrealkv::{Datastore, SurrealKvConfig};

use crate::route::{Granularity, Route, store_dir};

/// One opened store, shared by the transactions using it.
type Store = Arc<Datastore>;

/// The stores of one partitioned datastore.
pub struct Stores {
	/// Where the stores live.
	root: PathBuf,
	/// Per-store engine configuration. A partitioned datastore holds many stores,
	/// so this is expected to carry a far smaller memtable than a lone store would.
	config: SurrealKvConfig,
	/// How finely the keyspace is split.
	granularity: Granularity,
	/// Stores opened so far. Opening is idempotent: a second caller finds the
	/// first caller's store rather than opening the directory twice, which the
	/// engine would refuse because it holds its directory's lock.
	open: Mutex<BTreeMap<Route, Store>>,
	/// Routes whose directory exists on disk, whether or not they are open. A
	/// range scan consults this so it can reach a database that no transaction
	/// has touched in this process's lifetime.
	known: Mutex<BTreeMap<Route, ()>>,
	/// Whether a locked read conflicts only with writes, as the stores' engine
	/// reports it.
	///
	/// A property of the engine rather than of a transaction, but only readable
	/// through one, so it is read once here. Every store runs the same engine, so
	/// one store's answer is every store's.
	shared_locked_reads: bool,
}

impl Stores {
	/// Open the datastore at `root`, discovering the stores already there.
	pub async fn open(
		root: impl AsRef<Path>,
		config: SurrealKvConfig,
		granularity: Granularity,
	) -> Result<Arc<Self>> {
		let root = root.as_ref().to_path_buf();
		std::fs::create_dir_all(&root)
			.map_err(|e| Error::Datastore(format!("cannot create {}: {e}", root.display())))?;
		let known = discover(&root);
		let stores = Arc::new(Self {
			root,
			config,
			granularity,
			open: Mutex::new(BTreeMap::new()),
			known: Mutex::new(known),
			shared_locked_reads: false,
		});
		// The catalog store is on every transaction's path, so it is opened eagerly
		// rather than paying for a lazy open on the first query.
		let catalog = stores.store(Route::Catalog).await?;
		// Read the engine's locked-read semantics once, through a transaction
		// opened for no other purpose.
		let (probe, _) = catalog.new_transaction(TransactionType::Read).await?;
		let shared = probe.shared_locked_reads();
		probe.cancel().await?;
		// `shared_locked_reads` is set after the probe, so the field is rebuilt
		// rather than mutated through the `Arc`.
		Ok(Arc::new(Self {
			root: stores.root.clone(),
			config: stores.config.clone(),
			granularity: stores.granularity,
			open: Mutex::new(std::mem::take(&mut *stores.open.lock())),
			known: Mutex::new(std::mem::take(&mut *stores.known.lock())),
			shared_locked_reads: shared,
		}))
	}

	/// Whether a locked read conflicts only with writes ([`Transactable::shared_locked_reads`]).
	pub fn shared_locked_reads(&self) -> bool {
		self.shared_locked_reads
	}

	/// How finely this datastore splits its keyspace.
	pub fn granularity(&self) -> Granularity {
		self.granularity
	}

	/// Where `route`'s store lives.
	pub fn path_of(&self, route: Route) -> PathBuf {
		self.root.join(store_dir(route))
	}

	/// Every route whose store exists, catalog first then databases in key order.
	pub fn routes(&self) -> Vec<Route> {
		self.known.lock().keys().copied().collect()
	}

	/// The store for `route`, opening it if this is its first use.
	pub async fn store(&self, route: Route) -> Result<Store> {
		if let Some(s) = self.open.lock().get(&route) {
			return Ok(Arc::clone(s));
		}
		let dir = self.path_of(route);
		std::fs::create_dir_all(&dir)
			.map_err(|e| Error::Datastore(format!("cannot create {}: {e}", dir.display())))?;
		let path = dir
			.to_str()
			.ok_or_else(|| Error::Datastore(format!("path is not utf-8: {}", dir.display())))?;
		let ds = Arc::new(Datastore::new(path, self.config.clone()).await?);
		// Another task may have opened the same store while this one awaited; the
		// first one into the map wins and the loser's handle is dropped, because
		// two handles on one directory cannot both hold its lock.
		let mut open = self.open.lock();
		let entry = open.entry(route).or_insert_with(|| Arc::clone(&ds));
		self.known.lock().insert(route, ());
		Ok(Arc::clone(entry))
	}

	/// A backend transaction on `route`'s store.
	pub async fn transaction(
		&self,
		route: Route,
		write: TransactionType,
	) -> Result<Box<dyn Transactable>> {
		let store = self.store(route).await?;
		let (tx, _) = store.new_transaction(write).await?;
		Ok(tx)
	}

	/// Close every open store.
	pub async fn shutdown(&self) -> Result<()> {
		let stores: Vec<Store> = self.open.lock().values().cloned().collect();
		for s in stores {
			s.shutdown().await?;
		}
		Ok(())
	}
}

/// The routes whose directories already exist under `root`.
///
/// Read from the layout rather than from a manifest, so a store copied in or
/// restored from a backup is found without any bookkeeping to keep in step.
fn discover(root: &Path) -> BTreeMap<Route, ()> {
	let mut found = BTreeMap::new();
	if root.join(store_dir(Route::Catalog)).is_dir() {
		found.insert(Route::Catalog, ());
	}
	let ns_root = root.join("ns");
	let Ok(entries) = std::fs::read_dir(&ns_root) else {
		return found;
	};
	for ns_entry in entries.flatten() {
		let Some(ns) = parse_id(&ns_entry.file_name().to_string_lossy()) else {
			continue;
		};
		// A namespace-granularity store is the namespace directory itself; a
		// database-granularity one sits under its `db` subdirectory.
		if ns_entry.path().join("sstables").is_dir() {
			found.insert(Route::Namespace(ns), ());
		}
		let Ok(dbs) = std::fs::read_dir(ns_entry.path().join("db")) else {
			continue;
		};
		for db_entry in dbs.flatten() {
			if let Some(db) = parse_id(&db_entry.file_name().to_string_lossy()) {
				found.insert(Route::Database(ns, db), ());
			}
		}
	}
	found
}

/// A zero-padded id directory name, or `None` for anything else in the tree.
fn parse_id(name: &str) -> Option<u32> {
	if name.len() == 8 && name.bytes().all(|b| b.is_ascii_digit()) {
		name.parse().ok()
	} else {
		None
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn ids_parse_only_at_the_padded_width() {
		assert_eq!(parse_id("00000007"), Some(7));
		assert_eq!(parse_id("00000000"), Some(0));
		assert_eq!(parse_id("7"), None, "unpadded must not parse");
		assert_eq!(parse_id("0000000x"), None);
		assert_eq!(parse_id("sstables"), None);
		assert_eq!(parse_id(""), None);
	}

	#[test]
	fn discover_finds_both_granularities_and_ignores_strays() {
		let root = std::env::temp_dir().join(format!("kvsp-discover-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&root);
		for d in [
			"catalog/sstables",
			"ns/00000001/db/00000000/sstables",
			"ns/00000001/db/00000002/sstables",
			"ns/00000005/sstables",     // namespace-granularity store
			"ns/00000009/db/notanid/x", // stray, must be ignored
			"ns/bogus/db/00000000",     // stray namespace name
		] {
			std::fs::create_dir_all(root.join(d)).expect("create fixture");
		}
		let found = discover(&root);
		assert!(found.contains_key(&Route::Catalog));
		assert!(found.contains_key(&Route::Database(1, 0)));
		assert!(found.contains_key(&Route::Database(1, 2)));
		assert!(found.contains_key(&Route::Namespace(5)));
		assert!(!found.keys().any(|r| matches!(r, Route::Database(9, _))));
		assert!(!found.keys().any(|r| matches!(r, Route::Namespace(9))));
		let _ = std::fs::remove_dir_all(&root);
	}
}

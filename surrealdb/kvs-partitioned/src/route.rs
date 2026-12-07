//! Which store a key belongs to.
//!
//! The engine's keyspace spells a key's namespace and database into its prefix,
//! so the store a key belongs to is read off the key itself:
//!
//! ```text
//! /  *  <ns:u32 BE>  *  <db:u32 BE>  …     below the database level
//! /  *  <ns:u32 BE>  !  …                  namespace level
//! /  !  …                                  root level
//! ```
//!
//! Ids are big-endian, so a prefix comparison orders by id and a database's keys
//! form one contiguous run.
//!
//! How finely those runs are split into stores is a [`Granularity`]: one store per
//! database sizes each database from the filesystem, one store per namespace sizes
//! each namespace while keeping the store count down. Both are the same routing
//! function at different depths.

/// How finely the keyspace is split into stores.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Granularity {
	/// One store per database. A database's size is a filesystem read; the store
	/// count is the number of databases.
	#[default]
	Database,
	/// One store per namespace, its databases sharing it. A namespace's size is a
	/// filesystem read, a single database's is not; the store count is the number
	/// of namespaces.
	Namespace,
}

/// The store a key is routed to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Route {
	/// Root-level and namespace-level keys: the catalog, node records, cluster
	/// state, and the reclaim entries that must outlive the prefix they name.
	Catalog,
	/// One namespace's store, under [`Granularity::Namespace`].
	Namespace(u32),
	/// One database's store, under [`Granularity::Database`].
	Database(u32, u32),
}

/// Bytes a [`Route::Database`] key carries before its table.
pub const DB_PREFIX_LEN: usize = 11;
/// Bytes a [`Route::Namespace`] key carries before its database.
pub const NS_PREFIX_LEN: usize = 6;

/// The store `key` belongs to at `granularity`.
///
/// A key is routed below the catalog only when it spells the ids and the step
/// down that the granularity needs; anything shorter belongs to the catalog.
pub fn route(key: &[u8], granularity: Granularity) -> Route {
	if key.len() < NS_PREFIX_LEN || key[0] != b'/' || key[1] != b'*' {
		return Route::Catalog;
	}
	let ns = u32::from_be_bytes([key[2], key[3], key[4], key[5]]);
	match granularity {
		// A namespace-level key (`/*{ns}!…`) is the namespace's own catalog entry
		// and stays with the catalog; only what sits under a database moves.
		Granularity::Namespace => {
			if key.len() > NS_PREFIX_LEN && key[NS_PREFIX_LEN] == b'*' {
				Route::Namespace(ns)
			} else {
				Route::Catalog
			}
		}
		Granularity::Database => {
			if key.len() >= DB_PREFIX_LEN && key[6] == b'*' {
				let db = u32::from_be_bytes([key[7], key[8], key[9], key[10]]);
				Route::Database(ns, db)
			} else {
				Route::Catalog
			}
		}
	}
}

/// The prefix every key of `route` begins with; empty for the catalog, which is
/// whatever is left over rather than a contiguous run.
pub fn prefix_of(route: Route) -> Vec<u8> {
	match route {
		Route::Catalog => Vec::new(),
		Route::Namespace(ns) => {
			let mut p = Vec::with_capacity(NS_PREFIX_LEN + 1);
			p.push(b'/');
			p.push(b'*');
			p.extend_from_slice(&ns.to_be_bytes());
			p.push(b'*');
			p
		}
		Route::Database(ns, db) => {
			let mut p = Vec::with_capacity(DB_PREFIX_LEN);
			p.push(b'/');
			p.push(b'*');
			p.extend_from_slice(&ns.to_be_bytes());
			p.push(b'*');
			p.extend_from_slice(&db.to_be_bytes());
			p
		}
	}
}

/// Where a store is kept, relative to the datastore's directory.
///
/// Ids rather than names, so renaming a namespace or database moves no data.
pub fn store_dir(route: Route) -> String {
	match route {
		Route::Catalog => "catalog".to_string(),
		Route::Namespace(ns) => format!("ns/{ns:08}"),
		Route::Database(ns, db) => format!("ns/{ns:08}/db/{db:08}"),
	}
}

#[cfg(test)]
mod tests {
	use super::Granularity::{Database, Namespace};
	use super::*;

	fn db_key(ns: u32, db: u32, rest: &[u8]) -> Vec<u8> {
		let mut k = prefix_of(Route::Database(ns, db));
		k.extend_from_slice(rest);
		k
	}

	#[test]
	fn record_keys_route_to_their_database_or_namespace() {
		let k = db_key(1, 0, b"*person\x00*\x03bob\x00");
		assert_eq!(route(&k, Database), Route::Database(1, 0));
		assert_eq!(route(&k, Namespace), Route::Namespace(1));
	}

	#[test]
	fn index_keys_route_the_same_way_as_their_records() {
		let k = db_key(3, 2, b"*person\x00+\x00\x00\x00\x01*\x06bob\x00");
		assert_eq!(route(&k, Database), Route::Database(3, 2));
		assert_eq!(route(&k, Namespace), Route::Namespace(3));
	}

	#[test]
	fn table_definitions_route_with_their_data() {
		let k = db_key(7, 4, b"!tbperson\x00");
		assert_eq!(route(&k, Database), Route::Database(7, 4));
		assert_eq!(route(&k, Namespace), Route::Namespace(7));
	}

	#[test]
	fn root_level_keys_route_to_the_catalog_at_either_granularity() {
		for k in [&b"/!nsacme\x00"[..], &b"/!ndx"[..], &b"/!vs"[..], &b"!fl"[..]] {
			assert_eq!(route(k, Database), Route::Catalog, "{k:?}");
			assert_eq!(route(k, Namespace), Route::Catalog, "{k:?}");
		}
	}

	#[test]
	fn namespace_level_keys_stay_with_the_catalog_at_either_granularity() {
		// /*{ns}!db{name} — the database's catalog entry sits above the data.
		let mut k = vec![b'/', b'*'];
		k.extend_from_slice(&1u32.to_be_bytes());
		k.extend_from_slice(b"!dbapp\x00");
		assert_eq!(route(&k, Database), Route::Catalog);
		assert_eq!(route(&k, Namespace), Route::Catalog);
	}

	#[test]
	fn keys_too_short_to_name_a_store_route_to_the_catalog() {
		let full = prefix_of(Route::Database(1, 1));
		for cut in 0..DB_PREFIX_LEN {
			assert_eq!(route(&full[..cut], Database), Route::Catalog, "cut at {cut}");
		}
		for cut in 0..=NS_PREFIX_LEN {
			assert_eq!(route(&full[..cut], Namespace), Route::Catalog, "cut at {cut}");
		}
	}

	#[test]
	fn ids_are_big_endian_so_prefixes_sort_by_id() {
		let keys: Vec<Vec<u8>> = (0u32..5).map(|db| prefix_of(Route::Database(1, db))).collect();
		let mut sorted = keys.clone();
		sorted.sort();
		assert_eq!(keys, sorted, "database prefixes must ascend with their id");
	}

	#[test]
	fn store_dirs_are_distinct_and_id_keyed() {
		assert_eq!(store_dir(Route::Catalog), "catalog");
		assert_eq!(store_dir(Route::Namespace(1)), "ns/00000001");
		assert_eq!(store_dir(Route::Database(1, 0)), "ns/00000001/db/00000000");
		assert_ne!(store_dir(Route::Database(1, 0)), store_dir(Route::Database(0, 1)));
	}

	#[test]
	fn namespace_granularity_puts_every_database_of_a_namespace_together() {
		let a = db_key(5, 0, b"*t\x00*\x01x\x00");
		let b = db_key(5, 9, b"*t\x00*\x01y\x00");
		assert_ne!(route(&a, Database), route(&b, Database));
		assert_eq!(route(&a, Namespace), route(&b, Namespace));
	}
}

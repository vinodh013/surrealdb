//! The router, checked against keys a running datastore actually wrote.
//!
//! The fixture holds keys sampled from a 2.66M-key datastore of 13 namespaces and
//! 23 databases, each paired with the store it must route to. The expectation was
//! derived from the keyspace layout independently of the code under test, so this
//! catches a router that agrees with its own unit tests but not with the engine.

use std::collections::BTreeSet;

use surrealdb_kvs_partitioned::route::{Granularity, Route, route};

const FIXTURE: &str = include_str!("real_keys.tsv");

fn unhex(s: &str) -> Vec<u8> {
	(0..s.len())
		.step_by(2)
		.map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("valid hex"))
		.collect()
}

fn expected(spec: &str) -> Route {
	if spec == "catalog" {
		return Route::Catalog;
	}
	let mut it = spec.split(':');
	assert_eq!(it.next(), Some("db"), "unknown route spec: {spec}");
	let ns = it.next().expect("ns id").parse().expect("ns id is a number");
	let db = it.next().expect("db id").parse().expect("db id is a number");
	Route::Database(ns, db)
}

fn rows() -> impl Iterator<Item = (Vec<u8>, Route)> {
	FIXTURE.lines().filter(|l| !l.starts_with('#') && !l.trim().is_empty()).map(|l| {
		let (hex, spec) = l.split_once('\t').expect("fixture row is key\\troute");
		(unhex(hex), expected(spec))
	})
}

#[test]
fn every_real_key_routes_as_the_keyspace_says() {
	let mut checked = 0usize;
	for (key, want) in rows() {
		assert_eq!(route(&key, Granularity::Database), want, "key {}", hex(&key));
		checked += 1;
	}
	assert!(checked > 20_000, "fixture shrank unexpectedly: {checked} rows");
}

#[test]
fn the_fixture_covers_the_catalog_and_many_databases() {
	let seen: BTreeSet<Route> = rows().map(|(_, r)| r).collect();
	assert!(seen.contains(&Route::Catalog), "no catalog keys in the fixture");
	let dbs = seen.iter().filter(|r| matches!(r, Route::Database(..))).count();
	assert!(dbs >= 20, "expected many databases in the fixture, saw {dbs}");
}

#[test]
fn no_real_key_lands_in_a_database_without_naming_one() {
	// A database route must mean the key really does carry both ids.
	for (key, _) in rows() {
		if let Route::Database(ns, db) = route(&key, Granularity::Database) {
			assert!(key.len() >= 11, "short key routed to a database: {}", hex(&key));
			assert_eq!(&key[0..2], b"/*");
			assert_eq!(key[6], b'*');
			assert_eq!(u32::from_be_bytes([key[2], key[3], key[4], key[5]]), ns);
			assert_eq!(u32::from_be_bytes([key[7], key[8], key[9], key[10]]), db);
		}
	}
}

fn hex(b: &[u8]) -> String {
	b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Both granularities must agree about which namespace a key belongs to, and the
/// coarser one must merge exactly the databases the finer one separates.
#[test]
fn granularities_agree_on_the_namespace_and_differ_only_in_depth() {
	let mut dbs: BTreeSet<Route> = BTreeSet::new();
	let mut nss: BTreeSet<Route> = BTreeSet::new();
	for (key, _) in rows() {
		let fine = route(&key, Granularity::Database);
		let coarse = route(&key, Granularity::Namespace);
		match (fine, coarse) {
			(Route::Database(a, _), Route::Namespace(b)) => {
				assert_eq!(a, b, "granularities disagree on the namespace of {}", hex(&key));
				dbs.insert(fine);
				nss.insert(coarse);
			}
			(Route::Catalog, Route::Catalog) => {}
			(f, c) => panic!("inconsistent routing for {}: {f:?} vs {c:?}", hex(&key)),
		}
	}
	assert!(!dbs.is_empty() && !nss.is_empty());
	assert!(
		nss.len() < dbs.len(),
		"namespace granularity should open fewer stores: {} vs {}",
		nss.len(),
		dbs.len()
	);
}

//! Runs SurrealDB's own backend behaviour suite against the partitioned layout.
//!
//! `surrealdb-kvs-test` is the contract every storage backend is held to. Passing
//! it is what distinguishes a backend that works in its author's tests from one
//! the engine can be pointed at, so it is the gate this layout has to clear —
//! not the tests written alongside the routing code.
//!
//! Both split depths are registered, since routing at either depth is the same
//! code path at a different offset and both have to hold.

#![allow(clippy::unwrap_used)]

use std::process::ExitCode;

use surrealdb_kvs_partitioned::PartitionedDatastore;
use surrealdb_kvs_partitioned::route::Granularity;
use surrealdb_kvs_surrealkv::SurrealKvConfig;
use surrealdb_kvs_test::{TestBackend, TestDs};

/// A partitioned datastore in a fresh directory, kept alive with the datastore.
async fn ds(granularity: Granularity) -> TestDs {
	let dir = temp_dir::TempDir::new().unwrap();
	let path = dir.path().to_string_lossy().to_string();
	let ds =
		PartitionedDatastore::new(&path, SurrealKvConfig::default(), granularity).await.unwrap();
	TestDs::from_builder_with_guard(Box::new(ds), dir)
}

fn main() -> ExitCode {
	let backends = vec![
		TestBackend::new("partitioned-db", || ds(Granularity::Database)),
		TestBackend::new("partitioned-ns", || ds(Granularity::Namespace)),
	];
	surrealdb_kvs_test::run(backends)
}

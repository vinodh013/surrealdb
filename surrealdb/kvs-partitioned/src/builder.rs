//! The datastore handle a partitioned layout presents to the engine.
//!
//! Hands out [`PartitionedTransaction`]s over a set of [`Stores`], so from the
//! engine's side a partitioned datastore is an ordinary backend.

use std::sync::Arc;

use surrealdb_kvs::api::{BoxFut, Transactable};
use surrealdb_kvs::err::Result;
use surrealdb_kvs::{Metrics, TransactionBuilder, TransactionType};
use surrealdb_kvs_surrealkv::SurrealKvConfig;

use crate::route::Granularity;
use crate::store::Stores;
use crate::tx::PartitionedTransaction;

/// A datastore whose keyspace is split across one store per database.
pub struct PartitionedDatastore {
	stores: Arc<Stores>,
}

impl PartitionedDatastore {
	/// Open the datastore rooted at `path`.
	///
	/// `config` is applied to every store, so a deployment is expected to pass a
	/// far smaller memtable than a lone store would take: the engine's defaults
	/// size themselves for a datastore that is one store.
	pub async fn new(
		path: &str,
		config: SurrealKvConfig,
		granularity: Granularity,
	) -> Result<Self> {
		Ok(Self {
			stores: Stores::open(path, config, granularity).await?,
		})
	}

	/// Open the datastore described by a connection path's configuration.
	///
	/// The layout comes from the path's own query parameters, so a datastore is
	/// opened the way it was created without the operator having to remember.
	pub async fn open(path: &str, map: &surrealdb_cnf::ConfigMap) -> Result<Self> {
		let partitioned: crate::cnf::PartitionedConfig = map.load();
		Self::new(path, map.load::<SurrealKvConfig>(), partitioned.granularity).await
	}

	/// The stores this datastore is made of.
	pub fn stores(&self) -> &Arc<Stores> {
		&self.stores
	}
}

impl TransactionBuilder for PartitionedDatastore {
	fn name(&self) -> &'static str {
		"partitioned"
	}

	fn new_transaction(
		&self,
		write: TransactionType,
	) -> BoxFut<'_, Result<(Box<dyn Transactable>, bool)>> {
		Box::pin(async move {
			let tx = PartitionedTransaction::new(Arc::clone(&self.stores), write);
			// Local to the process: every store is a directory this process opens.
			Ok((Box::new(tx) as Box<dyn Transactable>, true))
		})
	}

	fn shutdown(&self) -> BoxFut<'_, Result<()>> {
		Box::pin(async move { self.stores.shutdown().await })
	}

	fn register_metrics(&self) -> Option<Metrics> {
		None
	}

	fn collect_u64_metric(&self, _metric: &str) -> Option<u64> {
		None
	}
}

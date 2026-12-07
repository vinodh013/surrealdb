//! A transaction that routes each operation to the store its key belongs to.
//!
//! # What the routing may and may not do
//!
//! A transaction may **read** from any store: a read spanning two stores needs no
//! atomicity between them, and the engine does span them — resolving a namespace
//! name to its id reads the catalog store, and the query that follows reads a
//! database store.
//!
//! A transaction must confine its **writes** to one store, because that is the
//! only way a commit is atomic without a two-phase protocol. That property comes
//! from the keyspace: a database's data and definitions sit under its own prefix,
//! and the reclaim entries that must outlive a deleted prefix sit in the catalog
//! alongside the catalog write that enqueues them.
//!
//! This is **enforced, not assumed**. A write to a second store fails the
//! transaction rather than being committed non-atomically, so a path that breaks
//! the assumption surfaces as a loud error instead of silent corruption.
//!
//! # Ranges
//!
//! A range may cover more than one store — `/*{ns}*` spans every database of a
//! namespace — so a range read gathers from each store it overlaps and merges the
//! results in key order before applying `skip` and `limit`. Keys are ordered the
//! same way inside a store and across stores, because the ids a route is built
//! from are big-endian, so merging is a sort rather than a re-interpretation.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use surrealdb_kvs::api::{BoxFut, KeysResult, ScanResult, Transactable};
use surrealdb_kvs::err::{Error, Result};
use surrealdb_kvs::{Key, KeyRange, TransactionType, Val};

use crate::route::{Route, prefix_of, route};
use crate::store::Stores;

/// A transaction over a partitioned datastore.
pub struct PartitionedTransaction {
	stores: Arc<Stores>,
	write: bool,
	done: AtomicBool,
	/// Backend transactions opened so far, one per store this transaction has
	/// touched. Opened on first use so a read-only query pays for nothing else.
	open: Mutex<BTreeMap<Route, Arc<dyn Transactable>>>,
	/// The store this transaction has written to, if any. A write to a second
	/// store is refused.
	wrote_to: Mutex<Option<Route>>,
}

impl PartitionedTransaction {
	pub fn new(stores: Arc<Stores>, write: TransactionType) -> Self {
		Self {
			stores,
			write: matches!(write, TransactionType::Write),
			done: AtomicBool::new(false),
			open: Mutex::new(BTreeMap::new()),
			wrote_to: Mutex::new(None),
		}
	}

	fn check_open(&self) -> Result<()> {
		if self.done.load(Ordering::Relaxed) {
			return Err(Error::TransactionFinished);
		}
		Ok(())
	}

	fn check_writeable(&self) -> Result<()> {
		self.check_open()?;
		if !self.write {
			return Err(Error::TransactionReadonly);
		}
		Ok(())
	}

	/// The backend transaction on `route`'s store, opening it on first use.
	async fn tx(&self, route: Route) -> Result<Arc<dyn Transactable>> {
		if let Some(tx) = self.open.lock().get(&route) {
			return Ok(Arc::clone(tx));
		}
		let kind = if self.write {
			TransactionType::Write
		} else {
			TransactionType::Read
		};
		let fresh: Arc<dyn Transactable> = Arc::from(self.stores.transaction(route, kind).await?);
		let mut open = self.open.lock();
		// A concurrent opener wins; its transaction is the one this one must use,
		// or the two would see different snapshots of the same store.
		Ok(Arc::clone(open.entry(route).or_insert(fresh)))
	}

	/// Claim `route` as the store this transaction writes to.
	///
	/// Refuses a second store rather than committing a write non-atomically.
	fn claim_write(&self, route: Route) -> Result<()> {
		let mut wrote = self.wrote_to.lock();
		match *wrote {
			None => {
				*wrote = Some(route);
				Ok(())
			}
			Some(held) if held == route => Ok(()),
			Some(held) => Err(Error::Transaction(format!(
				"a transaction may only write to one store: already wrote to {held:?}, \
				 then tried to write to {route:?}. This is the partitioned layout's \
				 single-writer rule; the write was refused rather than committed \
				 without atomicity"
			))),
		}
	}

	/// The stores a range overlaps, in key order.
	///
	/// A store is included when its prefix intersects the range. The catalog holds
	/// whatever is left over rather than a contiguous run, so it is always
	/// consulted — its keys may sit anywhere relative to a database's.
	fn overlapping(&self, rng: &KeyRange<'_>) -> Vec<Route> {
		let start = rng.start.as_ref();
		let end = rng.end.as_ref();
		let mut out = vec![Route::Catalog];
		for r in self.stores.routes() {
			if r == Route::Catalog {
				continue;
			}
			let p = prefix_of(r);
			// The store's keys all begin with `p`, so they lie in [p, p·0xff…).
			// It overlaps unless the range ends at or before the prefix, or starts
			// past everything the prefix can produce.
			let before = end <= p.as_slice();
			let after = start.len() >= p.len() && start[..p.len()] > p[..];
			let past = after && !start.starts_with(&p);
			if !before && !past {
				out.push(r);
			}
		}
		out
	}

	/// Read a range from every store it overlaps and merge in key order.
	async fn gather<T, F>(
		&self,
		rng: KeyRange<'_>,
		limit: u32,
		skip: u32,
		each: F,
	) -> Result<Vec<T>>
	where
		// Everything the closure is handed is owned — a shared handle on the
		// store's transaction and a range of its own — so the future it returns
		// borrows nothing and is `'static`.
		F: Fn(
			Arc<dyn Transactable>,
			KeyRange<'static>,
			u32,
		) -> BoxFut<'static, Result<Vec<(Vec<u8>, T)>>>,
	{
		let routes = self.overlapping(&rng);
		let owned = KeyRange {
			start: Key::from(rng.start.as_ref().to_vec()),
			end: Key::from(rng.end.as_ref().to_vec()),
		};
		// Each store is asked for `skip + limit`, since the entries it contributes
		// to the merged order are not known until every store has answered.
		let want = skip.saturating_add(limit);
		let mut merged: Vec<(Vec<u8>, T)> = Vec::new();
		for r in routes {
			let tx = self.tx(r).await?;
			let part = each(tx, owned.clone(), want).await?;
			merged.extend(part);
		}
		merged.sort_by(|a, b| a.0.cmp(&b.0));
		Ok(merged.into_iter().skip(skip as usize).take(limit as usize).map(|(_, v)| v).collect())
	}
}

impl Transactable for PartitionedTransaction {
	fn kind(&self) -> &'static str {
		"partitioned"
	}

	fn closed(&self) -> bool {
		self.done.load(Ordering::Relaxed)
	}

	fn writeable(&self) -> bool {
		self.write
	}

	fn cancel<'a>(&'a self) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			if self.done.swap(true, Ordering::SeqCst) {
				return Ok(());
			}
			let txs: Vec<Arc<dyn Transactable>> = self.open.lock().values().cloned().collect();
			let mut first_err = None;
			for tx in txs {
				if let Err(e) = tx.cancel().await {
					first_err.get_or_insert(e);
				}
			}
			match first_err {
				Some(e) => Err(e),
				None => Ok(()),
			}
		})
	}

	fn commit<'a>(&'a self) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			self.check_writeable()?;
			if self.done.swap(true, Ordering::SeqCst) {
				return Err(Error::TransactionFinished);
			}
			let target = *self.wrote_to.lock();
			let opened: Vec<(Route, Arc<dyn Transactable>)> =
				self.open.lock().iter().map(|(r, t)| (*r, Arc::clone(t))).collect();
			// Exactly one store can hold writes, so the commit is that store's and
			// is atomic by its own guarantee. Every other store was read from, and
			// its transaction is cancelled.
			let mut result = Ok(());
			for (r, tx) in opened {
				if Some(r) == target {
					result = tx.commit().await;
				} else {
					let _ = tx.cancel().await;
				}
			}
			result
		})
	}

	fn exists<'a>(&'a self, key: Key<'a>, version: Option<u64>) -> BoxFut<'a, Result<bool>> {
		Box::pin(async move {
			self.check_open()?;
			let r = route(key.as_ref(), self.stores.granularity());
			let tx = self.tx(r).await?;
			let owned = Key::from(key.as_ref().to_vec());
			tx.exists(owned, version).await
		})
	}

	fn get<'a>(&'a self, key: Key<'a>, version: Option<u64>) -> BoxFut<'a, Result<Option<Val>>> {
		Box::pin(async move {
			self.check_open()?;
			let r = route(key.as_ref(), self.stores.granularity());
			let tx = self.tx(r).await?;
			let owned = Key::from(key.as_ref().to_vec());
			tx.get(owned, version).await
		})
	}

	fn set<'a>(&'a self, key: Key<'a>, val: Val) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			self.check_writeable()?;
			let r = route(key.as_ref(), self.stores.granularity());
			self.claim_write(r)?;
			let tx = self.tx(r).await?;
			let owned = Key::from(key.as_ref().to_vec());
			tx.set(owned, val).await
		})
	}

	fn put<'a>(&'a self, key: Key<'a>, val: Val) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			self.check_writeable()?;
			let r = route(key.as_ref(), self.stores.granularity());
			self.claim_write(r)?;
			let tx = self.tx(r).await?;
			let owned = Key::from(key.as_ref().to_vec());
			tx.put(owned, val).await
		})
	}

	fn putc<'a>(&'a self, key: Key<'a>, val: Val, chk: Option<Val>) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			self.check_writeable()?;
			let r = route(key.as_ref(), self.stores.granularity());
			self.claim_write(r)?;
			let tx = self.tx(r).await?;
			let owned = Key::from(key.as_ref().to_vec());
			tx.putc(owned, val, chk).await
		})
	}

	fn del<'a>(&'a self, key: Key<'a>) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			self.check_writeable()?;
			let r = route(key.as_ref(), self.stores.granularity());
			self.claim_write(r)?;
			let tx = self.tx(r).await?;
			let owned = Key::from(key.as_ref().to_vec());
			tx.del(owned).await
		})
	}

	fn delc<'a>(&'a self, key: Key<'a>, chk: Option<&'a [u8]>) -> BoxFut<'a, Result<()>> {
		Box::pin(async move {
			self.check_writeable()?;
			let r = route(key.as_ref(), self.stores.granularity());
			self.claim_write(r)?;
			let tx = self.tx(r).await?;
			let owned = Key::from(key.as_ref().to_vec());
			let chk_owned = chk.map(<[u8]>::to_vec);
			tx.delc(owned, chk_owned.as_deref()).await
		})
	}

	fn keys<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, Result<KeysResult>> {
		Box::pin(async move {
			self.check_open()?;
			let keys = self
				.gather(rng, limit, skip, move |tx, r, want| {
					Box::pin(async move {
						let res = tx.keys(r, want, 0, version).await?;
						Ok(res.keys.into_iter().map(|k| (k.clone(), k)).collect())
					})
				})
				.await?;
			let key_bytes = keys.iter().map(|k: &Vec<u8>| k.len() as u64).sum();
			Ok(KeysResult {
				keys,
				key_bytes,
			})
		})
	}

	fn keysr<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, Result<KeysResult>> {
		Box::pin(async move {
			self.check_open()?;
			// Gathered ascending then reversed: the merge needs one key order, and
			// the backends' own reverse scans would each be reversed separately.
			let mut keys = self
				.gather(rng, limit, skip, move |tx, r, want| {
					Box::pin(async move {
						let res = tx.keysr(r, want, 0, version).await?;
						Ok(res.keys.into_iter().map(|k| (k.clone(), k)).collect())
					})
				})
				.await?;
			keys.reverse();
			let key_bytes = keys.iter().map(|k: &Vec<u8>| k.len() as u64).sum();
			Ok(KeysResult {
				keys,
				key_bytes,
			})
		})
	}

	fn scan<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, Result<ScanResult>> {
		Box::pin(async move {
			self.check_open()?;
			let values = self
				.gather(rng, limit, skip, move |tx, r, want| {
					Box::pin(async move {
						let res = tx.scan(r, want, 0, version).await?;
						Ok(res.values.into_iter().map(|(k, v)| (k.clone(), (k, v))).collect())
					})
				})
				.await?;
			Ok(tally(values))
		})
	}

	fn scanr<'a>(
		&'a self,
		rng: KeyRange<'a>,
		limit: u32,
		skip: u32,
		version: Option<u64>,
	) -> BoxFut<'a, Result<ScanResult>> {
		Box::pin(async move {
			self.check_open()?;
			let mut values = self
				.gather(rng, limit, skip, move |tx, r, want| {
					Box::pin(async move {
						let res = tx.scanr(r, want, 0, version).await?;
						Ok(res.values.into_iter().map(|(k, v)| (k.clone(), (k, v))).collect())
					})
				})
				.await?;
			values.reverse();
			Ok(tally(values))
		})
	}

	fn new_save_point(&self) -> BoxFut<'_, Result<()>> {
		Box::pin(async move {
			self.check_writeable()?;
			// Applied to every store already open, and to one opened later by the
			// write that needs it, since only one store can hold writes.
			let txs: Vec<Arc<dyn Transactable>> = self.open.lock().values().cloned().collect();
			for tx in txs {
				tx.new_save_point().await?;
			}
			Ok(())
		})
	}

	fn release_last_save_point(&self) -> BoxFut<'_, Result<()>> {
		Box::pin(async move {
			self.check_writeable()?;
			let txs: Vec<Arc<dyn Transactable>> = self.open.lock().values().cloned().collect();
			for tx in txs {
				tx.release_last_save_point().await?;
			}
			Ok(())
		})
	}

	fn rollback_to_save_point(&self) -> BoxFut<'_, Result<()>> {
		Box::pin(async move {
			self.check_writeable()?;
			let txs: Vec<Arc<dyn Transactable>> = self.open.lock().values().cloned().collect();
			for tx in txs {
				tx.rollback_to_save_point().await?;
			}
			Ok(())
		})
	}
}

/// Sum the key and value bytes of a merged scan.
fn tally(values: Vec<(Vec<u8>, Val)>) -> ScanResult {
	let key_bytes = values.iter().map(|(k, _)| k.len() as u64).sum();
	let value_bytes = values.iter().map(|(_, v)| v.len() as u64).sum();
	ScanResult {
		values,
		key_bytes,
		value_bytes,
	}
}

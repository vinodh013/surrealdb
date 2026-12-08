//! A storage layout in which the keyspace is split into one physical store per
//! database, or per namespace.
//!
//! The engine's keys spell their namespace and database into their prefix, and
//! databases never reference one another, so those runs of keys can be held in
//! stores of their own. That makes a store's size a filesystem metadata read
//! rather than a scan of its data, and gives per-store backup, snapshot and
//! compaction isolation.
//!
//! The split is as fine as a [`Granularity`] asks, and the database is the unit
//! worth splitting on: a database's store nests beneath its namespace's directory,
//! so a namespace's size is the sum of its databases' and costs nothing extra.
//! Splitting per namespace instead yields only the coarser figure, and exists to
//! bound the store count. Keys at or above the namespace level are held in one
//! shared catalog store.
//!
//! This crate is experimental and is not wired into the server. The default
//! layout is unchanged and does not pass through here.

pub mod builder;
pub mod cnf;
pub mod route;
pub mod store;
pub mod tx;

pub use builder::PartitionedDatastore;
pub use cnf::PartitionedConfig;
pub use route::{Granularity, Route, namespace_dir, prefix_of, route, store_dir};
pub use store::Stores;
pub use tx::PartitionedTransaction;

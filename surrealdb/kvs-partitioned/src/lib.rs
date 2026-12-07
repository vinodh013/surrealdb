//! A storage layout in which the keyspace is split into one physical store per
//! database, or per namespace.
//!
//! The engine's keys spell their namespace and database into their prefix, and
//! databases never reference one another, so those runs of keys can be held in
//! stores of their own. That makes a store's size a filesystem metadata read
//! rather than a scan of its data, and gives per-store backup, snapshot and
//! compaction isolation.
//!
//! The split is as fine as a [`Granularity`] asks: per database sizes each
//! database but opens a store for each, per namespace sizes each namespace with
//! one store per tenant. Keys at or above the namespace level are held in one
//! shared catalog store.
//!
//! This crate is experimental and is not wired into the server. The default
//! layout is unchanged and does not pass through here.

pub mod route;

pub use route::{Granularity, Route, prefix_of, route, store_dir};

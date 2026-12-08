//! Configuration of a partitioned datastore.

use surrealdb_cnf::{Config, ConfigMap};

use crate::route::Granularity;

/// How a partitioned datastore splits its keyspace, and the engine settings each
/// of its stores is opened with.
///
/// Read from the connection path's query parameters, so a datastore records its
/// own layout rather than depending on a flag being passed the same way next
/// time:
///
/// ```text
/// partitioned://data                            one store per database
/// partitioned://data?granularity=namespace      one store per namespace
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionedConfig {
	/// How finely to split. Defaults to one store per database, which answers for
	/// a database and, through the directory nesting, for its namespace too.
	pub granularity: Granularity,
}

impl Default for PartitionedConfig {
	fn default() -> Self {
		Self {
			granularity: Granularity::Database,
		}
	}
}

impl Config for PartitionedConfig {
	fn parse(&mut self, map: &ConfigMap) {
		map.parse_key_with("datastore_granularity", &mut self.granularity, |v| {
			match v.to_ascii_lowercase().as_str() {
				"database" | "db" => Some(Granularity::Database),
				"namespace" | "ns" => Some(Granularity::Namespace),
				_ => None,
			}
		});
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn parsed(value: &str) -> Granularity {
		ConfigMap::empty()
			.with_key_value("datastore_granularity", value)
			.load::<PartitionedConfig>()
			.granularity
	}

	#[test]
	fn the_default_is_one_store_per_database() {
		assert_eq!(PartitionedConfig::default().granularity, Granularity::Database);
		assert_eq!(
			ConfigMap::empty().load::<PartitionedConfig>().granularity,
			Granularity::Database
		);
	}

	#[test]
	fn both_spellings_of_each_granularity_parse() {
		assert_eq!(parsed("database"), Granularity::Database);
		assert_eq!(parsed("db"), Granularity::Database);
		assert_eq!(parsed("namespace"), Granularity::Namespace);
		assert_eq!(parsed("ns"), Granularity::Namespace);
		assert_eq!(parsed("NAMESPACE"), Granularity::Namespace, "case is not significant");
	}

	#[test]
	fn an_unreadable_value_leaves_the_default_rather_than_guessing() {
		// Silently choosing a layout would put a tenant's data somewhere the next
		// start would not look for it.
		assert_eq!(parsed("per-table"), Granularity::Database);
		assert_eq!(parsed(""), Granularity::Database);
	}
}

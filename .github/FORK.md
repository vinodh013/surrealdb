# Carrying this change across upstream releases

This crate is a fork-local addition to SurrealDB. This file records what diverges
from upstream, what upstream API it leans on, and what to check after pulling a
new release — so the change survives an update instead of being rediscovered.

## Where the fork's work lives

- `main` — fork-local only: this file and `.github/workflows/fork-upstream-check.yml`.
  Nothing here is ever contributed upstream.
- `feature/partitioned-storage` — the change itself, kept as commits that could be
  proposed as they stand. `main`'s fork-local files are deliberately not on it.

## What diverges from upstream

Most of the change is a new crate under `surrealdb/kvs-partitioned/`, which
upstream has no opinion about. The rest registers it:

| file | change |
| --- | --- |
| `Cargo.toml` | the crate as a workspace member and dependency |
| `Cargo.lock` | its entry |
| `surrealdb/kvs-any/src/community.rs` | the `partitioned://` provider, behind `kv-partitioned` |
| `surrealdb/{kvs-any,core,embedded,engine-local,server}/Cargo.toml` | the feature chain, off by default |

Check how far the divergence has grown with:

```bash
git diff --stat upstream/main..HEAD -- . ':(exclude)surrealdb/kvs-partitioned'
```

Those registration files are the conflict surface. A release that reworks the
provider list or the feature chain will conflict there; the crate itself will
not.

## Updating to a new upstream release

```bash
git fetch upstream
git rebase upstream/main
cargo test -p surrealdb-kvs-partitioned      # the real check
```

The rebase itself rarely conflicts, because fourteen lines in two files is a
small target. **A clean rebase is not the same as a working build.** The crate
implements an upstream trait, so an upstream change can leave it compiling-broken
without any conflict at all.

`surrealdb/kvs/src/api.rs`, which declares that trait, is actively developed —
it had around eighty commits by the 4.1 development line. Expect to fix this
crate occasionally, especially across a major version.

## Upstream API this crate depends on

What to look at first when a build breaks after an update.

### `surrealdb-kvs`

| item | how it is used | if it changes |
| --- | --- | --- |
| `Transactable` | implemented by `PartitionedTransaction`, **19 required methods** | the main exposure: a new required method is a compile error until implemented, and must be given routing behaviour, not just a stub |
| `TransactionBuilder` | called to open a backend transaction per store | a signature change breaks `store.rs` |
| `TransactionType` | read vs write | low risk |
| `Key`, `KeyRange` | every routed operation | a representation change touches every method |
| `KeysResult`, `ScanResult` | the shapes range reads merge into | new fields must be filled in `tally()` and the `keys`/`keysr` arms |
| `Val`, `BoxFut`, `err::{Error, Result}` | throughout | low risk |

### `surrealdb-kvs-surrealkv`

| item | how it is used | if it changes |
| --- | --- | --- |
| `Datastore::new(path, config)` | opens one store per route | a signature change breaks `Stores::store` |
| `SurrealKvConfig` | per-store configuration | see the note on defaults below |

## Behaviour that must keep holding

These are the invariants the design rests on. A new upstream release can break
them without breaking the build, so they are worth re-checking rather than
assuming.

1. **Keys spell their namespace and database into their prefix**, as
   `/` `*` `<ns:u32 BE>` `*` `<db:u32 BE>`. `route()` reads that layout directly.
   Covered by `tests/real_keys.rs` against keys sampled from a real datastore —
   regenerate that fixture from a current release after a major upgrade.
2. **A transaction's writes stay within one store.** Enforced, not assumed: a
   write to a second store fails the transaction. If an upstream change
   introduces a path that legitimately writes across stores, it will surface as
   that error rather than as corruption.
3. **Reclaim entries that must outlive a deleted prefix stay in the catalog
   store.** Namespace and database reclaims belong there; index and doc-ID
   reclaims belong in the database's own store. If upstream changes what `/!rc`
   entries mean, revisit this split.
4. **A database's directory nests under its namespace's**, which is what makes a
   namespace's size the sum of its databases'. Pinned by tests in `route.rs`.

## Per-store configuration

Upstream's `SurrealKvConfig` defaults assume a datastore is one store: on a 32 GiB
host they resolve to roughly a 1 GiB memtable and a 15 GiB block cache **per
store**. A partitioned datastore holds many stores, so a deployment must pass a
much smaller per-store memtable, and ideally one block cache shared across
stores, rather than taking the defaults.

Nothing in this crate overrides those defaults — the caller supplies the config —
so this is a deployment note, not a code one.

## Not built here

Deliberately absent, because it is the part most likely to be redesigned on
review, and the part with the largest upstream conflict surface:

- CLI flags and backend registration in `kvs-any` — would touch upstream files
- Moving `/!ic`, `/!eq`, `/!gf`, `/!tm` and index-scoped `/!rc` entries into
  database stores — a **persisted-format change**, needing upgrade-test coverage
  in `language-tests/tests/upgrade/`
- `INFO FOR DB USAGE` / `INFO FOR NS USAGE`

Until those exist, the layout is a migration destination that `partition-bench`
can produce and measure, not something a running server can serve.

## Upstream discussion

Proposed at https://github.com/surrealdb/surrealdb/issues/7756. The open question
that decides whether this shape is the right one — a routing backend over
`kvs-any`, versus partitioning inside `surrealkv` by key prefix — was unanswered
when this was written.

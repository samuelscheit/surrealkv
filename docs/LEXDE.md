# LexDE storage guarantees

## Design against SurrealKV v1.4.0 (b0e974d5)

* `src/transaction.rs:394-430,1407-1434` pins a snapshot and only submits explicit
  locked reads. For a serializable tree, retain every point lookup (including misses)
  and entire half-open scan predicate (including gaps, history and unconsumed tails).
  Savepoint rollback cannot make the caller forget a value. Read-only snapshots
  serialize at their start. Keep snapshot isolation as the upstream default.
* `src/ring/pipeline.rs:977-1059` claims before validation. Keep its hash index for
  points. Associate sorted write keys and range tombstones with the very same claim
  and retirement watermark. A lower claim absent from the snapshot must either be
  aborted or disjoint, even if its ring slot is still unpublished or already reused.
  Live checkpoint replacement cannot preserve old snapshots across timelines.
* `src/ring/pipeline.rs:1320-1381,1553-1560` assigns sequence numbers, moves large
  values to the value log and spends batches before publishing. Archive independent
  inline WAL batches in commit order, after assignment and before losing the values.
  Publish durable segments only for successfully applied groups, before acknowledging
  them. Refuse gaps or a forked timeline. Restore complete batches through an exact
  inclusive end sequence into a fresh store, without the original SSTs or value log.
* `src/lsm.rs:699-767` removes old WAL files. A periodic copy can miss a rotation
  and even a complete copy can reference reclaimed values. A sequence-zero archive
  trades retention space for independence from checkpoint and manifest lifetimes.

## Opening the store

```rust
use surrealkv::{IsolationLevel, Options, TreeBuilder, recover_to};

let opts = Options::default()
    .with_isolation_level(IsolationLevel::Serializable)
    .with_versioning(true, 0)
    .with_path("/data/live".into());
let tree = TreeBuilder::with_options(opts.clone().with_wal_archive("/backup/ledger")).build()?;
let mut tx = tree.begin()?;
tx.set(b"balance", b"100")?;
tx.commit().await?;
let target = tree.visible_sequence();
recover_to("/backup/ledger", opts.with_path("/data/restored".into()), target)?;
tree.close().await?;
```

Retry the **entire** transaction on `Error::TransactionWriteConflict`. Historical
reads conservatively conflict with any concurrent change to that key. Predicates
cover the declared range even if the caller only consumes a page. Long-running
transactions retain conflict history. Live checkpoint replacement is unavailable
with either option enabled. Creating checkpoints remains supported.

## Recovery contract

* Start on an empty tree with a dedicated empty archive directory on a native
  filesystem. Use separate paths. Reopen with the same archive and versioning
  setting. Encryption and custom orderings are refused. Protect the plaintext
  backups as carefully as the database.
* One immutable `.skwal` per flushed group includes the timeline ID, predecessor
  sequence, length-framed inline WAL batches and a CRC32. Keep all segments and
  `ARCHIVE_ID`. A group is staged durably in `PENDING`, then the primary WAL and
  value log are synced, the group is applied and the archive rename is synced
  before visibility. This forces immediate durability and adds synchronous I/O.
  An archive failure after apply stops the tree. Reopen it to resolve the
  outcome against primary recovery. Never assume an I/O error means rollback.
* Recovery reads only sealed groups. A primary restart reconciles a pending
  group with the recovered primary sequence and can publish its confirmed
  prefix. The source checks the chain at open. Space and startup verification
  grow with archive history. There is no retention or checkpoint rebasing.
* Record `visible_sequence()` at desired recovery boundaries. It is a global
  watermark and can include concurrent commits. Use zero or an exact batch end.
  A sequence in an abandoned allocation, inside a batch or beyond the archive
  fails. Application timestamps may be backdated and are not commit order.
* `recover_to` is synchronous. Supply compatible options for a fresh path with
  an existing parent and no archive configured. It stages a manifest and
  ordinary WAL, then publishes the directory. Open it normally for WAL replay.
  The restored store is independent. A new archive cannot currently start on
  a nonempty restored tree.

## SurrealDB 4.1

In the root Cargo manifest, use a path relative to that manifest. For a manifest
one level below the repository root with this fork beside the repository:

```toml
[patch.crates-io]
surrealkv = { path = "../../surrealkv" }
```

In `surrealdb-kvs-surrealkv` 4.1.0, extend `Datastore::options` with
`.with_isolation_level(IsolationLevel::Serializable)` and pass a dedicated
per-store archive path when configuring the native open. Patch the adapter as
well to expose these settings to the caller. The dependency override alone
retains snapshot isolation and no archive. The adapter already maps
`TransactionWriteConflict` and uses `Mode::ReadWrite` for writers.

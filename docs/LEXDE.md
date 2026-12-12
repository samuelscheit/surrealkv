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

## Etappe 0 review invariants (d9d6881f6032)

* `src/transaction.rs:410-425`, `src/snapshot.rs:84-88` and
  `src/compaction/compactor.rs:263-282`: sample visibility under the same shard
  lock that publishes the reader. A horizon-first scan must see the registration
  or precede the sample.
* `src/lsm.rs:2739-2762` and `src/archive.rs:158-210`: sequence alone cannot
  distinguish forks. The primary must independently bind every recoverable
  batch boundary to its SHA-256 chain before WAL append. Confirm only the
  recovered boundary, including when a group was torn.
* `src/archive.rs:25-34,119-127,282-318`: require Unix directory sync and
  persist the entire resolved path through the root, even on a retry.
* `src/archive.rs:295-311` and `src/wal/recovery.rs:244-254`: avoid building a
  history-sized restore WAL. Flush staged tables in order and release them
  before publication. Keep the destination absent on invalid input.

## Opening the store

```rust
use surrealkv::{IsolationLevel, Options, TreeBuilder, recover_to_checkpoint};

let opts = Options::default()
    .with_isolation_level(IsolationLevel::Serializable)
    .with_versioning(true, 0)
    .with_path("/data/live".into());
let tree = TreeBuilder::with_options(opts.clone().with_wal_archive("/backup/ledger")).build()?;
let mut tx = tree.begin()?;
tx.set(b"balance", b"100")?;
tx.commit().await?;
let checkpoint = tree.archive_checkpoint().expect("archiving enabled");
// Persist all fields together outside the archive before relying on this prefix.
recover_to_checkpoint("/backup/ledger", opts.with_path("/data/restored".into()), &checkpoint)?;
tree.close().await?;
```

Retry the **entire** transaction on `Error::TransactionWriteConflict`. Historical
reads conservatively conflict with any concurrent change to that key. Predicates
cover the declared range even if the caller only consumes a page. Long-running
transactions retain conflict history. Live checkpoint replacement is unavailable
with either option enabled. Creating checkpoints remains supported.

## Recovery contract

* Start on an empty tree with a dedicated empty archive directory on a native
  Unix filesystem that supports directory fsync. On creation and reopen,
  directory sync walks from the resolved leaf through the filesystem root.
  An existing parent may still need a sync after an interrupted or concurrent
  creation. Use separate paths. Reopen with the
  same archive and versioning setting. Encryption and custom orderings are
  refused. Protect the plaintext backups as carefully as the database.
* Each immutable `.skwal` contains the timeline ID, predecessor sequence and
  digest, length-framed inline WAL batches, final digest and CRC32. Starting
  with 32 zero bytes, each batch advances the digest to
  `SHA-256(previous_digest || inline_WAL_batch)`. The sequence is encoded in
  the batch. Keep every segment and both stores' `ARCHIVE_ID` files.
  The new format (`SKVA02`) rejects archives without this chain.
* Before WAL append, the writer durably stages `PENDING` and atomically records
  the old boundary and each possible batch end with its digest on the primary.
  After sync and apply, the primary records only the confirmed boundary. The
  archive rename is synced before visibility. This forces immediate durability
  and adds synchronous I/O. A failure after apply stops the tree. Reopen to
  resolve the outcome. Never assume an I/O error means rollback.
* Recovery reads only sealed groups. A primary restart uses the recovered
  sequence to select the expected digest from the primary. It can publish
  a pending prefix only on an exact match. Chain verification at open and
  archive space grow with history. There is no retention or checkpoint rebasing.
* Capture `Tree::archive_checkpoint()` on the primary and save the complete
  `ArchiveCheckpoint` in independent trusted storage. Its opaque timeline ID
  includes the format and versioning mode. The sequence and chain digest come
  from the same published group. The result can include concurrent commits
  just before their visibility to readers. A tree without an archive returns
  `None`. This small record is separate from a database checkpoint.
* `recover_to_checkpoint` compares the timeline, sequence and digest of the
  requested prefix before publication. A mismatch discards staging. Even for a
  target within a group, the entire segment must pass its own integrity checks.
  The independent digest authenticates only the prefix through that target.
* Use `recover_to` only with a trusted archive. Its internal checks accept a
  consistent alternative history on the same timeline. `visible_sequence()`
  supplies a sequence alone. Zero and exact batch ends are valid targets.
  Gaps, positions inside a batch and sequences beyond the archive fail.
  Application timestamps may be backdated and do not define commit order.
* Both restore functions are synchronous. Supply compatible options for a fresh
  path with archiving disabled. Missing parents are created. Replay writes
  inline values to private SSTables. A batch that exceeds a fresh arena goes
  directly to a sorted table, as during WAL recovery. Each merge opens at most
  eight inputs, preserves the encoded versions and range deletions, then
  removes the inputs. The published manifest has one L0 table for a nonempty
  prefix and none for sequence zero. Memory still depends on the largest batch,
  table indexes, filters and range deletion metadata. Subsequent writes use
  the configured value log. A new archive cannot currently start on a
  nonempty restored tree.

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

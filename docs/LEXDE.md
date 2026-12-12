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

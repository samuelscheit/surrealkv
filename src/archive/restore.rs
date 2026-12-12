use std::path::Path;
use std::sync::Arc;

use super::chain::{visit, Boundary};
use super::{invalid, segment};
use crate::levels::{write_plain_manifest, MANIFEST_FORMAT_VERSION};
use crate::memtable::MemTable;
use crate::vfs::{CreateOpts, FsWriter};
use crate::wal::recovery::replay_batch;
use crate::{Options, Result};

/// Build an unpublished database directly from inline batches. Its only
/// recovery log is the original archive. No staged WAL needs replay on open.
pub(super) fn restore(opts: Arc<Options>, dir: &Path, id: &[u8], target: u64) -> Result<()> {
	let fs = &*opts.fs;
	// Keep archive values inline in the restored SSTs. The live VLog keeps
	// a handle and metadata for every rotated file, which would otherwise
	// grow with the full history. Subsequent writes use the configured VLog.
	let mut count = 0u32;
	let mut flush = |table: Arc<MemTable>, _oversized: bool| -> Result<()> {
		count = count.checked_add(1).ok_or_else(|| invalid("too many restored tables"))?;
		table.flush(u64::from(count), Arc::clone(&opts), None, opts.vlog_value_threshold, false)?;
		Ok(())
	};
	let mut current = Arc::new(MemTable::new(opts.max_memtable_size));
	let mut previous = Boundary::default();
	while previous.seq < target {
		let mut reached = false;
		previous = visit(fs, &segment(dir, previous.seq), id, previous, |end, batch, _| {
			if end.seq <= target {
				replay_batch(&mut current, &batch, opts.max_memtable_size, &mut flush)?;
				reached = end.seq == target;
			}
			Ok(())
		})?;
		if previous.seq >= target && !reached {
			return Err(invalid("target must be the last sequence of a transaction"));
		}
	}
	if !current.is_empty() {
		flush(current, false)?;
	}

	// Fresh IDs are consecutive in commit order. L0 reads newest first.
	let levels = (0..opts.level_count).map(|level| {
		let n = if level == 0 {
			count
		} else {
			0
		};
		(0..n).rev().map(|index| u64::from(index) + 1)
	});
	let file = fs.create_new(&opts.manifest_file_path(0), CreateOpts::default())?;
	write_plain_manifest(
		FsWriter(Arc::clone(&file)),
		MANIFEST_FORMAT_VERSION,
		u64::from(count) + 1,
		0,
		target,
		levels,
		&[],
	)?;
	file.sync()?;
	Ok(())
}

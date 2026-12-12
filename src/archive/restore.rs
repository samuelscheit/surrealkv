use std::path::Path;
use std::sync::Arc;

use super::chain::{visit, Boundary};
use super::{invalid, segment};
use crate::iter::{BoxedLSMIterator, MergingIterator};
use crate::levels::{write_plain_manifest, LevelManifest, MANIFEST_FORMAT_VERSION};
use crate::sstable::table::TableWriter;
use crate::vfs::{CreateOpts, FsWriter};
use crate::wal::replay::{Replay, ReplayTable};
use crate::{LSMIterator, Options, Result};

/// Build an unpublished database directly from inline batches. Its only
/// recovery log is the original archive. No staged WAL needs replay on open.
pub(super) fn restore(opts: Arc<Options>, dir: &Path, id: &[u8], target: u64) -> Result<Boundary> {
	let fs = &*opts.fs;
	// Keep archive values inline in the restored SSTs. The live VLog keeps
	// a handle and metadata for every rotated file, which would otherwise
	// grow with the full history. Subsequent writes use the configured VLog.
	let mut runs = Runs {
		opts: &opts,
		next_id: 1,
		tiers: Vec::new(),
	};
	let mut replay = Replay::new(opts.max_memtable_size, |table| runs.push(table));
	let mut previous = Boundary::default();
	let mut reached = previous;
	while previous.seq < target {
		previous = visit(fs, &segment(dir, previous.seq), id, previous, |end, batch, _| {
			if end.seq <= target {
				replay.push(batch)?;
				reached = end;
			}
			Ok(())
		})?;
		if previous.seq >= target && reached.seq != target {
			return Err(invalid("target must be the last sequence of a transaction"));
		}
	}
	replay.finish()?;

	let final_table = runs.finish()?;
	let levels = (0..opts.level_count).map(|level| final_table.filter(|_| level == 0).into_iter());
	let file = fs.create_new(&opts.manifest_file_path(0), CreateOpts::default())?;
	write_plain_manifest(
		FsWriter(Arc::clone(&file)),
		MANIFEST_FORMAT_VERSION,
		runs.next_id,
		0,
		target,
		levels,
		&[],
	)?;
	file.sync()?;
	Ok(reached)
}

// Each tier holds fewer than FAN_IN closed files, each representing the
// same number of flushes. Carrying full tiers avoids rewriting the entire
// prefix on every eighth flush. Only IDs survive between merges.
const FAN_IN: usize = 8;

struct Runs<'a> {
	opts: &'a Arc<Options>,
	next_id: u64,
	tiers: Vec<Vec<u64>>,
}

impl Runs<'_> {
	fn push(&mut self, table: ReplayTable) -> Result<()> {
		let mut id = match table {
			ReplayTable::Memory(table) => self.write(&mut table.iter())?,
			ReplayTable::Direct(batch) => {
				let (id, mut writer) = self.writer()?;
				writer.add_batch(&batch)?;
				writer.finish()?;
				id
			}
		};
		for tier in 0.. {
			if tier == self.tiers.len() {
				self.tiers.push(Vec::new());
			}
			let pending = &mut self.tiers[tier];
			pending.push(id);
			if pending.len() < FAN_IN {
				break;
			}
			let inputs = std::mem::take(pending);
			id = self.merge(inputs)?;
		}
		Ok(())
	}

	fn finish(&mut self) -> Result<Option<u64>> {
		let mut output = None;
		for mut inputs in std::mem::take(&mut self.tiers) {
			inputs.extend(output);
			output = match inputs.as_slice() {
				[] => None,
				[id] => Some(*id),
				_ => Some(self.merge(inputs)?),
			};
		}
		// Intermediate files are private scratch. Only the final run must
		// survive a crash. Its directory is synced before publication.
		if let Some(id) = output {
			self.opts.fs.sync_file(&self.opts.sstable_file_path(id))?;
		}
		Ok(output)
	}

	fn merge(&mut self, ids: Vec<u64>) -> Result<u64> {
		let fs = &*self.opts.fs;
		let inputs = ids
			.iter()
			.map(|&id| LevelManifest::load_table_in(fs, id, Arc::clone(self.opts)))
			.collect::<Result<Vec<_>>>()?;
		let children = inputs
			.iter()
			.map(|table| {
				Ok(Box::new(table.iter(None)?.without_cache_fill()) as BoxedLSMIterator<'_>)
			})
			.collect::<Result<Vec<_>>>()?;
		// Use the raw merge, without the compaction iterator's visibility,
		// retention and deletion policies. Sequences are unique across runs.
		let output = self.write(&mut MergingIterator::new(
			children,
			Arc::clone(&self.opts.internal_comparator),
		))?;
		drop(inputs);
		for id in ids {
			fs.remove_file(&self.opts.sstable_file_path(id))?;
		}
		Ok(output)
	}

	fn writer(&mut self) -> Result<(u64, TableWriter<FsWriter>)> {
		let id = self.next_id;
		self.next_id = id.checked_add(1).ok_or_else(|| invalid("too many restored tables"))?;
		let file =
			self.opts.fs.create_new(&self.opts.sstable_file_path(id), CreateOpts::default())?;
		Ok((id, TableWriter::new(FsWriter(file), id, Arc::clone(self.opts), 0)))
	}

	fn write(&mut self, iter: &mut dyn LSMIterator) -> Result<u64> {
		let (id, mut writer) = self.writer()?;
		let mut valid = iter.seek_first()?;
		while valid {
			// All input runs originate here. Every range deletion has a raw
			// entry, from which TableWriter::add also rebuilds its metadata.
			writer.add(iter.key().to_owned(), iter.value_encoded()?)?;
			valid = iter.next()?;
		}
		writer.finish()?;
		Ok(id)
	}
}

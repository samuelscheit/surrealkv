//! A second, self-contained WAL stream. A segment holds one commit group,
//! with one ordinary inline WAL batch per transaction. Keep the staging file
//! until the primary WAL has decided the group, including across a crash.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::batch::Batch;
use crate::levels::LevelManifest;
use crate::lockfile::LockFile;
use crate::vfs::{Fs, FsKind};
use crate::wal::{self, Wal};
use crate::{rt, BytewiseComparator, Comparator, Error, Options, Result, Tree};

const ID: &str = "ARCHIVE_ID";
const PENDING: &str = "PENDING";
const MAGIC: &[u8] = b"SKVA01";

fn invalid(why: &str) -> Error {
	Error::InvalidArgument(format!("WAL archive: {why}"))
}

pub(crate) fn validate(opts: &Options) -> Result<()> {
	if cfg!(target_family = "wasm")
		|| opts.fs.kind() != FsKind::Std
		|| opts.key_manager.is_some()
		|| opts.encryption_context.is_some()
		|| opts.comparator.name() != BytewiseComparator::default().name()
	{
		return Err(invalid("requires a native, unencrypted, bytewise tree"));
	}
	Ok(())
}

fn identity(opts: &Options, bytes: Vec<u8>) -> Result<Vec<u8>> {
	if bytes.len() != MAGIC.len() + 17
		|| !bytes.starts_with(MAGIC)
		|| bytes.last() != Some(&u8::from(opts.enable_versioning))
	{
		return Err(invalid("incompatible archive format or versioning setting"));
	}
	Ok(bytes)
}

fn segment(dir: &Path, previous: u64) -> PathBuf {
	dir.join(format!("{previous:020}.skwal"))
}

fn seal(data: &mut Vec<u8>) {
	data.extend_from_slice(&crc32fast::hash(data).to_le_bytes());
}

// Check the whole segment before exposing a record. The previous visible
// sequence links groups even if an unsuccessful commit consumed LSM numbers.
fn visit(
	data: &[u8],
	id: &[u8],
	previous: u64,
	mut record: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<u64> {
	let (body, crc) = data.split_at(data.len().saturating_sub(4));
	if crc != crc32fast::hash(body).to_le_bytes() {
		return Err(invalid("segment checksum mismatch"));
	}
	let mut rest = body
		.strip_prefix(id)
		.and_then(|b| b.strip_prefix(&previous.to_le_bytes()))
		.ok_or_else(|| invalid("wrong timeline or predecessor"))?;
	let mut end = previous;
	while !rest.is_empty() {
		let (size, bytes) = rest.split_at_checked(4).ok_or(Error::InvalidBatchRecord)?;
		let size = u32::from_le_bytes(size.try_into().unwrap()) as usize;
		let (raw, tail) = bytes.split_at_checked(size).ok_or(Error::InvalidBatchRecord)?;
		let batch = Batch::decode(raw)?;
		if batch.is_empty()
			|| batch.starting_seq_num <= end
			|| (end != previous && end.checked_add(1) != Some(batch.starting_seq_num))
			|| batch.value_pointers().next().is_some()
		{
			return Err(invalid("invalid batch order or external value"));
		}
		end = batch
			.starting_seq_num
			.checked_add(u64::from(batch.count()) - 1)
			.ok_or(Error::InvalidBatchRecord)?;
		record(end, raw)?;
		rest = tail;
	}
	if end == previous {
		return Err(invalid("empty segment"));
	}
	Ok(end)
}

pub(crate) struct Archive {
	fs: Arc<dyn Fs>,
	dir: PathBuf,
	id: Vec<u8>,
	lock: Mutex<LockFile>,
}

impl Archive {
	#[allow(
		clippy::disallowed_methods,
		reason = "canonical paths for native-only archive isolation"
	)]
	pub(crate) fn attach(opts: &Options, visible: u64) -> Result<Option<Arc<Self>>> {
		let fs = &*opts.fs;
		let source = opts.path.join(ID);
		let Some(dir) = &opts.wal_archive else {
			if fs.kind() == FsKind::Std && fs.try_exists(&source)? {
				return Err(invalid("reopen this database with its archive"));
			}
			return Ok(None);
		};
		validate(opts)?;
		fs.create_dir_all(dir)?;
		let live = opts.path.canonicalize()?;
		let resolved = dir.canonicalize()?;
		if resolved.starts_with(&live) || live.starts_with(&resolved) {
			return Err(invalid("database and archive directories must be disjoint"));
		}
		if let Some(parent) = resolved.parent() {
			fs.sync_dir(parent)?;
		}
		let mut lock = fs.lock_file(dir);
		lock.acquire()?;
		let meta = dir.join(ID);
		let initialized = fs.try_exists(&meta)?;
		if !initialized
			&& (visible != 0
				|| fs.read_dir(dir)?.iter().any(|e| e.name != LockFile::LOCK_FILE_NAME))
		{
			return Err(invalid("missing identity or nonempty archive directory"));
		}
		let id = if fs.try_exists(&source)? {
			identity(opts, fs.read(&source)?)?
		} else {
			if visible != 0 || initialized {
				return Err(invalid("start an archive on an empty tree with a new directory"));
			}
			let mut id = MAGIC.to_vec();
			id.extend_from_slice(&rand::random::<[u8; 16]>());
			id.push(u8::from(opts.enable_versioning));
			fs.replace_atomic(&source, &id)?;
			id
		};
		if !initialized {
			fs.replace_atomic(&meta, &id)?;
		}
		if fs.read(&meta)? != id {
			return Err(invalid("archive belongs to another database"));
		}
		let archive = Arc::new(Self {
			fs: Arc::clone(&opts.fs),
			dir: dir.clone(),
			id,
			lock: Mutex::new(lock),
		});
		archive.reconcile(visible)?;
		Ok(Some(archive))
	}

	pub(crate) fn close(&self) -> Result<()> {
		self.lock.lock().release()
	}

	fn reconcile(&self, visible: u64) -> Result<()> {
		let mut end = 0;
		let mut count = 0;
		while self.fs.try_exists(&segment(&self.dir, end))? {
			let data = self.fs.read(&segment(&self.dir, end))?;
			end = visit(&data, &self.id, end, |_, _| Ok(()))?;
			count += 1;
		}
		if self
			.fs
			.read_dir(&self.dir)?
			.iter()
			.filter(|e| Path::new(&e.name).extension().is_some_and(|s| s == "skwal"))
			.count()
			!= count
			|| visible < end
		{
			return Err(invalid("missing segment or primary behind archive"));
		}
		let pending = self.dir.join(PENDING);
		if visible == end {
			if self.fs.try_exists(&pending)? {
				self.fs.remove_file(&pending)?;
			}
			return Ok(());
		}
		// Primary recovery may have kept a whole group or only its complete
		// prefix. Never publish an unconfirmed record from the staging file.
		let data = self.fs.read(&pending)?;
		let mut kept = self.header(end);
		let mut found = false;
		visit(&data, &self.id, end, |seq, raw| {
			if seq <= visible {
				kept.extend_from_slice(&(raw.len() as u32).to_le_bytes());
				kept.extend_from_slice(raw);
				found = seq == visible;
			}
			Ok(())
		})?;
		if !found {
			return Err(invalid("primary sequence absent from pending group"));
		}
		seal(&mut kept);
		self.fs.replace_atomic(&pending, &kept)?;
		self.publish(end)
	}

	fn header(&self, previous: u64) -> Vec<u8> {
		let mut bytes = self.id.clone();
		bytes.extend_from_slice(&previous.to_le_bytes());
		bytes
	}

	pub(crate) async fn stage(
		self: &Arc<Self>,
		previous: u64,
		batches: &[Batch],
		stamp: bool,
	) -> Result<()> {
		let mut bytes = self.header(previous);
		for batch in batches {
			let size_at = bytes.len();
			bytes.extend_from_slice(&[0; 4]);
			if batch.prepared.is_some() {
				batch.encode_into(&mut bytes)?;
			} else {
				// Value separation would leave pointers into the live database.
				let mut inline = batch.clone();
				inline.prepare_inline(None, stamp)?;
				inline.encode_into(&mut bytes)?;
			}
			let size =
				u32::try_from(bytes.len() - size_at - 4).map_err(|_| Error::BatchTooLarge)?;
			bytes[size_at..size_at + 4].copy_from_slice(&size.to_le_bytes());
		}
		seal(&mut bytes);
		let archive = Arc::clone(self);
		rt::run_blocking(move || archive.fs.replace_atomic(&archive.dir.join(PENDING), &bytes))
			.await
	}

	fn publish(&self, previous: u64) -> Result<()> {
		let dest = segment(&self.dir, previous);
		if self.fs.try_exists(&dest)? {
			return Err(invalid("refusing to overwrite a segment"));
		}
		self.fs.rename(&self.dir.join(PENDING), &dest)?;
		self.fs.sync_dir(&self.dir)?;
		Ok(())
	}

	pub(crate) async fn finish(self: &Arc<Self>, previous: u64) -> Result<()> {
		let archive = Arc::clone(self);
		rt::run_blocking(move || archive.publish(previous)).await
	}
}

/// Reconstruct an independent database in a new directory at an inclusive
/// transaction end sequence, or zero for an empty database. Open it afterwards
/// with the same options. The destination must have archiving disabled.
///
/// Reads immutable segments only, so the source may remain open. Stages the
/// native manifest and WAL beside the destination and renames only on success.
/// Run this synchronous operation on a blocking thread.
#[allow(
	clippy::disallowed_methods,
	reason = "exclusive directory creation for a native-only restore"
)]
pub fn recover_to(archive: impl AsRef<Path>, mut opts: Options, target: u64) -> Result<()> {
	opts.validate()?;
	validate(&opts)?;
	let fs = Arc::clone(&opts.fs);
	let dir = archive.as_ref();
	let dest = opts.path.clone();
	if opts.wal_archive.is_some() || dest.as_os_str().is_empty() || fs.try_exists(&dest)? {
		return Err(invalid("restore needs a fresh destination with archiving disabled"));
	}
	let parent = dest.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
	let id = identity(&opts, fs.read(&dir.join(ID))?)?;
	let stage = parent.join(format!(".skv-restore-{:032x}", rand::random::<u128>()));
	std::fs::create_dir(&stage)?;
	opts.path.clone_from(&stage);
	let result = (|| {
		Tree::create_directory_structure(&opts)?;
		LevelManifest::new_in(&*fs, Arc::new(opts.clone()))?;
		let mut log = Wal::open(&opts.wal_dir(), wal::Options::for_tree(&opts)?)?;
		let mut previous = 0;
		while previous < target {
			let data = fs.read(&segment(dir, previous))?;
			let mut reached = false;
			previous = visit(&data, &id, previous, |end, raw| {
				if end <= target {
					log.append(raw)?;
					reached = end == target;
				}
				Ok(())
			})?;
			if previous >= target && !reached {
				return Err(invalid("target must be the last sequence of a transaction"));
			}
		}
		log.close()?;
		drop(log);
		crate::lsm::sync_directory_structure(&opts)?;
		if fs.try_exists(&dest)? {
			return Err(invalid("destination already exists"));
		}
		fs.rename(&stage, &dest)?;
		fs.sync_dir(parent)?;
		Ok(())
	})();
	if result.is_err() {
		let _ = fs.remove_dir_all(&stage);
	}
	result
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
	use super::*;
	use crate::TreeBuilder;

	#[tokio::test]
	async fn a_group_can_be_cut_only_between_batches_even_after_a_torn_primary_tail() {
		let root = tempfile::tempdir().unwrap();
		let dir = root.path().join("archive");
		let opts = Options::default().with_path(root.path().join("live")).with_wal_archive(&dir);
		opts.fs.create_dir_all(&opts.path).unwrap();
		let archive = Archive::attach(&opts, 0).unwrap().unwrap();
		let mut first = Batch::new(1);
		first.set(b"a".to_vec(), b"first".to_vec(), 0).unwrap();
		let mut second = Batch::new(2);
		second.set(b"a".to_vec(), b"second".to_vec(), 0).unwrap();
		second.set(b"b".to_vec(), b"second".to_vec(), 0).unwrap();
		archive.stage(0, &[first, second], false).await.unwrap();
		archive.finish(0).await.unwrap();
		let copy = |name| Options::default().with_path(root.path().join(name));
		assert!(recover_to(&dir, copy("partial"), 2).is_err());
		for (seq, name, value) in [(1, "one", "first"), (3, "both", "second")] {
			recover_to(&dir, copy(name), seq).unwrap();
			let db = TreeBuilder::with_options(copy(name)).build().unwrap();
			assert_eq!(db.begin().unwrap().get(b"a").unwrap().unwrap(), value.as_bytes());
			assert_eq!(db.begin().unwrap().get(b"b").unwrap().is_some(), seq == 3);
			db.close().await.unwrap();
		}
		archive.fs.rename(&segment(&dir, 0), &dir.join(PENDING)).unwrap();
		archive.reconcile(1).unwrap();
		assert!(recover_to(&dir, copy("past"), 3).is_err());
		recover_to(&dir, copy("confirmed"), 1).unwrap();
	}
}

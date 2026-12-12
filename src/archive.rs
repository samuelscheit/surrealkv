//! A second, self-contained WAL stream. A segment holds one commit group,
//! with one ordinary inline WAL batch per transaction. Keep the staging file
//! until the primary WAL has decided the group, including across a crash.

mod chain;
mod restore;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use chain::{primary, visit, Boundary};
use parking_lot::Mutex;

use crate::batch::Batch;
use crate::lockfile::LockFile;
use crate::vfs::{Fs, FsKind};
use crate::{rt, Error, Options, Result, Tree};
#[cfg(unix)]
use crate::{BytewiseComparator, Comparator};

const ID: &str = "ARCHIVE_ID";
const PENDING: &str = "PENDING";
const MAGIC: &[u8] = b"SKVA02";
const ID_LEN: usize = MAGIC.len() + 17;

fn invalid(why: &str) -> Error {
	Error::InvalidArgument(format!("WAL archive: {why}"))
}

#[cfg(not(unix))]
pub(crate) fn validate(_: &Options) -> Result<()> {
	Err(std::io::Error::new(
		std::io::ErrorKind::Unsupported,
		"WAL archiving and recovery require Unix directory fsync",
	)
	.into())
}

#[cfg(unix)]
pub(crate) fn validate(opts: &Options) -> Result<()> {
	if opts.fs.kind() != FsKind::Std
		|| opts.key_manager.is_some()
		|| opts.encryption_context.is_some()
		|| opts.comparator.name() != BytewiseComparator::default().name()
	{
		return Err(invalid("requires a native, unencrypted, bytewise tree"));
	}
	Ok(())
}

// A sync of a leaf cannot persist the entry naming it in its parent.
// Remember the existing ancestor before create_dir_all hides that boundary.
pub(crate) fn create_durable_dir(fs: &dyn Fs, path: &Path) -> Result<()> {
	let mut dirs = Vec::new();
	for ancestor in path.ancestors() {
		let dir = if ancestor.as_os_str().is_empty() {
			Path::new(".")
		} else {
			ancestor
		};
		dirs.push(dir);
		if fs.try_exists(dir)? {
			break;
		}
	}
	fs.create_dir_all(path)?;
	for dir in dirs {
		fs.sync_dir(dir)?;
	}
	Ok(())
}

fn identity(opts: &Options, bytes: Vec<u8>) -> Result<Vec<u8>> {
	if bytes.len() != ID_LEN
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

pub(crate) struct StagedGroup {
	archive: Arc<Archive>,
	previous: u64,
	end: Boundary,
}

impl StagedGroup {
	pub(crate) async fn finish(self) -> Result<()> {
		rt::run_blocking(move || {
			let archive = self.archive;
			self.end.confirm(&*archive.fs, &archive.source, &archive.id)?;
			archive.publish(self.previous)?;
			*archive.tip.lock() = self.end;
			Ok(())
		})
		.await
	}
}

pub(crate) struct Archive {
	fs: Arc<dyn Fs>,
	dir: PathBuf,
	id: Vec<u8>,
	source: PathBuf,
	tip: Mutex<Boundary>,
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
		create_durable_dir(fs, dir)?;
		let live = opts.path.canonicalize()?;
		let resolved = dir.canonicalize()?;
		if resolved.starts_with(&live) || live.starts_with(&resolved) {
			return Err(invalid("database and archive directories must be disjoint"));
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
		let (id, confirmed) = if fs.try_exists(&source)? {
			primary(opts, &fs.read(&source)?, visible)?
		} else {
			if visible != 0 || initialized {
				return Err(invalid("start an archive on an empty tree with a new directory"));
			}
			let mut id = MAGIC.to_vec();
			id.extend_from_slice(&rand::random::<[u8; 16]>());
			id.push(u8::from(opts.enable_versioning));
			Boundary::default().confirm(fs, &source, &id)?;
			(id, Boundary::default())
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
			source,
			tip: Mutex::new(confirmed),
			lock: Mutex::new(lock),
		});
		archive.reconcile(confirmed)?;
		Ok(Some(archive))
	}

	pub(crate) fn close(&self) -> Result<()> {
		self.lock.lock().release()
	}

	fn reconcile(&self, confirmed: Boundary) -> Result<()> {
		let mut end = Boundary::default();
		let mut count = 0;
		while self.fs.try_exists(&segment(&self.dir, end.seq))? {
			end = visit(&*self.fs, &segment(&self.dir, end.seq), &self.id, end, |_, _, _| Ok(()))?;
			count += 1;
		}
		if self
			.fs
			.read_dir(&self.dir)?
			.iter()
			.filter(|e| Path::new(&e.name).extension().is_some_and(|s| s == "skwal"))
			.count()
			!= count
			|| confirmed.seq < end.seq
		{
			return Err(invalid("missing segment or primary behind archive"));
		}
		let pending = self.dir.join(PENDING);
		if confirmed.seq == end.seq {
			if confirmed != end {
				return Err(invalid("primary and archive histories diverged"));
			}
			if self.fs.try_exists(&pending)? {
				self.fs.remove_file(&pending)?;
				self.fs.sync_dir(&self.dir)?;
			}
			return Ok(());
		}
		// Primary recovery may have kept a whole group or only its complete
		// prefix. Never publish an unconfirmed record from the staging file.
		let mut kept = end.header(&self.id);
		let mut found = false;
		visit(&*self.fs, &pending, &self.id, end, |boundary, _, raw| {
			if boundary.seq <= confirmed.seq {
				kept.extend_from_slice(&(raw.len() as u32).to_le_bytes());
				kept.extend_from_slice(raw);
				found = boundary == confirmed;
			}
			Ok(())
		})?;
		if !found {
			return Err(invalid("primary chain absent from pending group"));
		}
		kept.extend_from_slice(&confirmed.digest);
		seal(&mut kept);
		confirmed.confirm(&*self.fs, &self.source, &self.id)?;
		self.fs.replace_atomic(&pending, &kept)?;
		self.publish(end.seq)
	}

	pub(crate) async fn stage(
		self: &Arc<Self>,
		previous: u64,
		batches: &[Batch],
		stamp: bool,
	) -> Result<StagedGroup> {
		let mut end = *self.tip.lock();
		if previous != end.seq {
			return Err(invalid("primary visibility changed outside archive"));
		}
		let mut bytes = end.header(&self.id);
		let mut intent = bytes.clone();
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
			end = end.advance(batch, &bytes[size_at + 4..])?;
			end.append(&mut intent);
		}
		bytes.extend_from_slice(&end.digest);
		seal(&mut bytes);
		seal(&mut intent);
		let archive = Arc::clone(self);
		rt::run_blocking(move || {
			archive.fs.replace_atomic(&archive.dir.join(PENDING), &bytes)?;
			// Bind every possible recovered prefix on the primary before the
			// first WAL record can be written. Keep the prior tip for aborts.
			archive.fs.replace_atomic(&archive.source, &intent)?;
			Ok(StagedGroup {
				archive,
				previous,
				end,
			})
		})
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
}

/// Reconstruct an independent database in a new directory at an inclusive
/// transaction end sequence, or zero for an empty database. Open it afterwards
/// with the same options. The destination must have archiving disabled.
///
/// Reads immutable segments only, so the source may remain open. Stages the
/// native manifest and tables beside the destination and renames only on success.
/// Run this synchronous operation on a blocking thread.
#[allow(
	clippy::disallowed_methods,
	reason = "exclusive directory creation for a native-only restore"
)]
pub fn recover_to(archive: impl AsRef<Path>, mut opts: Options, target: u64) -> Result<()> {
	validate(&opts)?;
	opts.validate()?;
	let fs = Arc::clone(&opts.fs);
	let dir = archive.as_ref();
	let dest = opts.path.clone();
	if opts.wal_archive.is_some() || dest.as_os_str().is_empty() || fs.try_exists(&dest)? {
		return Err(invalid("restore needs a fresh destination with archiving disabled"));
	}
	let parent = dest.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
	let id = identity(&opts, fs.read(&dir.join(ID))?)?;
	create_durable_dir(&*fs, parent)?;
	let stage = parent.join(format!(".skv-restore-{:032x}", rand::random::<u128>()));
	std::fs::create_dir(&stage)?;
	opts.path.clone_from(&stage);
	let result = (|| {
		Tree::create_directory_structure(&opts)?;
		restore::restore(Arc::new(opts.clone()), dir, &id, target)?;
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

#[cfg(all(test, unix))]
mod tests {
	use super::*;
	use crate::TreeBuilder;

	#[tokio::test]
	#[allow(clippy::disallowed_methods, reason = "check canonical directory sync observations")]
	async fn nested_archive_primary_and_restore_sync_every_new_link() {
		let root = tempfile::tempdir().unwrap();
		let root = root.path().canonicalize().unwrap();
		let archive = root.join("backup/deep/archive");
		let live =
			Options::default().with_path(root.join("source/deep/db")).with_wal_archive(&archive);
		let db = TreeBuilder::with_options(live).build().unwrap();
		let out = Options::default().with_path(root.join("copies/deep/restored"));
		recover_to(&archive, out, 0).unwrap();
		db.close().await.unwrap();
		let synced = crate::lsm::SYNCED_DIRECTORIES.lock();
		for dir in ["backup", "source", "copies"] {
			let mut calls = synced.iter();
			for path in [root.join(dir).join("deep"), root.join(dir), root.clone()] {
				assert!(
					calls.any(|observed| *observed == path),
					"missing sync of {}",
					path.display()
				);
			}
		}
	}

	#[tokio::test]
	async fn primary_chain_write_failures_reconcile_only_durable_batches() {
		use crate::levels::{fail_replacements, ReplaceFailure};

		for at in [ReplaceFailure::BeforeRename, ReplaceFailure::AfterRename] {
			for skip in [0, 1] {
				let root = tempfile::tempdir().unwrap();
				let dir = root.path().join("archive");
				let opts =
					Options::default().with_path(root.path().join("live")).with_wal_archive(&dir);
				let db = TreeBuilder::with_options(opts.clone()).build().unwrap();
				fail_replacements(&opts.path.join(ID), at, skip, 1);
				let mut txn = db.begin().unwrap();
				txn.set(b"k", b"v").unwrap();
				assert!(txn.commit().await.is_err());
				assert_eq!(db.is_stopped(), skip == 1);
				assert_eq!(db.visible_sequence(), 0);
				db.close().await.unwrap();

				// An intent failure precedes the WAL, a confirmation failure
				// follows it. The rename outcome cannot change that decision.
				let db = TreeBuilder::with_options(opts.clone()).build().unwrap();
				assert_eq!(db.visible_sequence(), skip as u64);
				assert_eq!(db.begin().unwrap().get(b"k").unwrap().is_some(), skip == 1);
				assert!(!opts.fs.try_exists(&dir.join(PENDING)).unwrap());
				assert_eq!(opts.fs.try_exists(&segment(&dir, 0)).unwrap(), skip == 1);
				db.close().await.unwrap();
			}
		}
	}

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
		let staged = archive.stage(0, &[first, second], false).await.unwrap();
		let intent = opts.fs.read(&opts.path.join(ID)).unwrap();
		staged.finish().await.unwrap();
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
		opts.fs.replace_atomic(&opts.path.join(ID), &intent).unwrap();
		archive.close().unwrap();
		assert!(Archive::attach(&opts, 2).is_err());
		let _reopened = Archive::attach(&opts, 1).unwrap().unwrap();
		assert!(recover_to(&dir, copy("past"), 3).is_err());
		recover_to(&dir, copy("confirmed"), 1).unwrap();
	}
}

#[cfg(all(test, not(unix)))]
#[test]
fn unsupported_platform_refuses_archive_and_restore_before_io() {
	let opts = Options::default().with_path("live".into());
	for result in
		[opts.clone().with_wal_archive("archive").validate(), recover_to("archive", opts, 0)]
	{
		assert!(matches!(result, Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::Unsupported));
	}
}

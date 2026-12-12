#![cfg(unix)]
#![allow(clippy::disallowed_methods, reason = "native filesystem crash and corruption fixtures")]

use std::path::Path;
use std::process::Command;

use surrealkv::{recover_to, IsolationLevel, Options, TreeBuilder};

fn options(path: &Path) -> Options {
	Options::default()
		.with_path(path.into())
		.with_versioning(true, 0)
		.with_enable_vlog(true)
		.with_vlog_value_threshold(16)
		.with_isolation_level(IsolationLevel::Serializable)
}

#[tokio::test]
async fn crash_writer() {
	let Some(root) = std::env::var_os("SKV_CRASH_FIXTURE") else {
		return;
	};
	let root = Path::new(&root);
	let opts = options(&root.join("live")).with_wal_archive(root.join("archive"));
	let db = TreeBuilder::with_options(opts).build().unwrap();
	let mut first = db.begin().unwrap();
	first.set_at(b"key", vec![42; 80_000], 10).unwrap();
	first.set_at(b"row", b"first", 10).unwrap();
	first.commit().await.unwrap();
	assert_eq!(db.visible_sequence(), 2);
	db.create_checkpoint(root.join("checkpoint")).unwrap();
	let mut second = db.begin().unwrap();
	second.set_at(b"key", b"second", 20).unwrap();
	second.delete_range(b"r", b"s").unwrap();
	second.commit().await.unwrap();
	assert_eq!(db.visible_sequence(), 4);
	let mut last = db.begin().unwrap();
	last.delete(b"key").unwrap();
	last.commit().await.unwrap();
	assert_eq!(db.visible_sequence(), 5);
	std::process::exit(73);
}

#[tokio::test]
async fn crash_restore_across_checkpoint_without_original_files() {
	let dir = tempfile::tempdir().unwrap();
	let root = dir.path();
	let status = Command::new(std::env::current_exe().unwrap())
		.args(["--exact", "crash_writer", "--nocapture"])
		.env("SKV_CRASH_FIXTURE", root)
		.status()
		.unwrap();
	assert_eq!(status.code(), Some(73));
	let archive = root.join("archive");
	let opts = options(&root.join("live")).with_wal_archive(archive.clone());
	let db = TreeBuilder::with_options(opts).build().unwrap();
	assert_eq!(db.visible_sequence(), 5);
	let mut next = db.begin().unwrap();
	next.set(b"restart", b"yes").unwrap();
	next.commit().await.unwrap();
	db.close().await.unwrap();
	std::fs::remove_dir_all(root.join("live")).unwrap();
	std::fs::remove_dir_all(root.join("checkpoint")).unwrap();
	for seq in [0, 2, 4, 5, 6] {
		let opts = options(&root.join(seq.to_string()));
		recover_to(&archive, opts.clone(), seq).unwrap();
		assert!(recover_to(&archive, opts.clone(), seq).is_err());
		let restored = TreeBuilder::with_options(opts).build().unwrap();
		assert_eq!(restored.visible_sequence(), seq);
		let t = restored.begin().unwrap();
		assert_eq!(
			t.get(b"key").unwrap(),
			match seq {
				2 => Some(vec![42; 80_000]),
				4 => Some(b"second".to_vec()),
				_ => None,
			}
		);
		if seq == 4 {
			assert_eq!(t.get_at(b"key", 10).unwrap(), Some(vec![42; 80_000]));
		}
		assert_eq!(t.get(b"row").unwrap().is_some(), seq == 2);
		assert_eq!(t.get(b"restart").unwrap().is_some(), seq == 6);
		drop(t);
		restored.close().await.unwrap();
	}
	for seq in [1, 3, 7] {
		let opts = options(&root.join(seq.to_string()));
		assert!(recover_to(&archive, opts.clone(), seq).is_err());
		assert!(!opts.path.exists());
	}
}

#[tokio::test]
async fn missing_or_corrupt_segments_and_wrong_database_are_refused() {
	let dir = tempfile::tempdir().unwrap();
	let root = dir.path();
	let archive = root.join("archive");
	let live = options(&root.join("live")).with_wal_archive(archive.clone());
	let db = TreeBuilder::with_options(live.clone()).build().unwrap();
	for i in 0..3 {
		let mut t = db.begin().unwrap();
		t.set(b"key", vec![i]).unwrap();
		t.commit().await.unwrap();
	}
	db.close().await.unwrap();
	let other = options(&root.join("other")).with_wal_archive(archive.clone());
	assert!(TreeBuilder::with_options(other).build().is_err());
	assert!(TreeBuilder::with_options(options(&root.join("live"))).build().is_err());
	let mut files: Vec<_> = std::fs::read_dir(&archive)
		.unwrap()
		.map(|e| e.unwrap().path())
		.filter(|p| p.extension().is_some_and(|s| s == "skwal"))
		.collect();
	files.sort();
	assert_eq!(files.len(), 3);
	let mut bytes = std::fs::read(&files[1]).unwrap();
	std::fs::remove_file(&files[1]).unwrap();
	assert!(recover_to(&archive, options(&root.join("gap")), 3).is_err());
	assert!(TreeBuilder::with_options(live.clone()).build().is_err());
	bytes[12] ^= 1;
	std::fs::write(&files[1], bytes).unwrap();
	assert!(recover_to(&archive, options(&root.join("corrupt")), 3).is_err());
	recover_to(&archive, options(&root.join("intact")), 1).unwrap();
}

#[tokio::test]
async fn reopen_finishes_a_durable_group_and_discards_an_unlogged_group() {
	let dir = tempfile::tempdir().unwrap();
	let root = dir.path();
	let archive = root.join("archive");
	let opts = options(&root.join("live")).with_wal_archive(archive.clone());
	let db = TreeBuilder::with_options(opts.clone()).build().unwrap();
	let mut t = db.begin().unwrap();
	t.set(b"one", b"v").unwrap();
	t.commit().await.unwrap();
	db.close().await.unwrap();
	let first = archive.join("00000000000000000000.skwal");
	let pending = archive.join("PENDING");
	// State after the primary group sync and before publishing the archive rename.
	std::fs::rename(&first, &pending).unwrap();
	let db = TreeBuilder::with_options(opts.clone()).build().unwrap();
	assert!(first.is_file() && !pending.exists());
	db.close().await.unwrap();
	// The primary has no later group. A staging file alone cannot advance it.
	std::fs::write(&pending, b"unconfirmed").unwrap();
	let db = TreeBuilder::with_options(opts).build().unwrap();
	assert_eq!(db.visible_sequence(), 1);
	assert!(!pending.exists());
	db.close().await.unwrap();
}

#[tokio::test]
async fn archive_failure_before_logging_fails_the_commit_and_preserves_the_next_boundary() {
	let dir = tempfile::tempdir().unwrap();
	let root = dir.path();
	let archive = root.join("archive");
	let opts = options(&root.join("live")).with_wal_archive(archive.clone());
	let db = TreeBuilder::with_options(opts).build().unwrap();
	let pending = archive.join("PENDING");
	std::fs::create_dir(&pending).unwrap();
	let mut t = db.begin().unwrap();
	t.set(b"lost", b"bad").unwrap();
	assert!(t.commit().await.is_err());
	assert_eq!(db.visible_sequence(), 0);
	std::fs::remove_dir(&pending).unwrap();
	let mut t = db.begin().unwrap();
	t.set(b"ok", b"good").unwrap();
	t.commit().await.unwrap();
	let end = db.visible_sequence();
	assert_eq!(end, 2);
	let out = options(&root.join("copy"));
	recover_to(&archive, out.clone(), end).unwrap();
	let restored = TreeBuilder::with_options(out).build().unwrap();
	assert_eq!(restored.begin().unwrap().get(b"lost").unwrap(), None);
	assert_eq!(restored.begin().unwrap().get(b"ok").unwrap().unwrap(), b"good");
	restored.close().await.unwrap();
	db.close().await.unwrap();
}

#[tokio::test]
async fn refuses_unrelated_files_nonempty_sources_and_mismatched_versioning() {
	let dir = tempfile::tempdir().unwrap();
	let root = dir.path();
	let archive = root.join("archive");
	let opts = options(&root.join("live"));
	std::fs::create_dir(&archive).unwrap();
	std::fs::write(archive.join("important"), b"keep").unwrap();
	assert!(TreeBuilder::with_options(opts.clone().with_wal_archive(&archive)).build().is_err());
	assert_eq!(std::fs::read(archive.join("important")).unwrap(), b"keep");
	let db = TreeBuilder::with_options(opts.clone()).build().unwrap();
	let mut t = db.begin().unwrap();
	t.set(b"before", b"v").unwrap();
	t.commit().await.unwrap();
	db.close().await.unwrap();
	assert!(TreeBuilder::with_options(opts.clone().with_wal_archive(root.join("new")))
		.build()
		.is_err());
	let existing = TreeBuilder::with_options(opts).build().unwrap();
	assert!(existing.begin().unwrap().get(b"before").unwrap().is_some());
	existing.close().await.unwrap();
	let source = options(&root.join("fresh")).with_wal_archive(root.join("separate"));
	let db = TreeBuilder::with_options(source.clone()).build().unwrap();
	db.close().await.unwrap();
	assert!(TreeBuilder::with_options(source.with_versioning(false, 0)).build().is_err());
	assert!(recover_to(
		root.join("separate"),
		options(&root.join("bad")).with_versioning(false, 0),
		0
	)
	.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_commits_restore_an_exact_prefix_of_whole_transactions() {
	let dir = tempfile::tempdir().unwrap();
	let root = dir.path();
	let archive = root.join("archive");
	let opts = Options::default().with_path(root.join("live")).with_wal_archive(&archive);
	let db = TreeBuilder::with_options(opts).build().unwrap();
	let mut tasks = tokio::task::JoinSet::new();
	for i in 0..32u8 {
		let mut t = db.begin().unwrap();
		t.set(&[i, 0], b"a").unwrap();
		t.set(&[i, 1], b"b").unwrap();
		tasks.spawn(async move {
			t.commit().await.unwrap();
		});
	}
	while let Some(done) = tasks.join_next().await {
		done.unwrap();
	}
	assert_eq!(db.visible_sequence(), 64);
	for end in [2, 32, 62, 64] {
		let opts = Options::default().with_path(root.join(end.to_string()));
		recover_to(&archive, opts.clone(), end).unwrap();
		let db = TreeBuilder::with_options(opts).build().unwrap();
		let t = db.begin().unwrap();
		let mut count = 0;
		for i in 0..32u8 {
			let a = t.get(&[i, 0]).unwrap().is_some();
			assert_eq!(a, t.get(&[i, 1]).unwrap().is_some());
			count += u64::from(a);
		}
		assert_eq!(count * 2, end);
		db.close().await.unwrap();
	}
	db.close().await.unwrap();
}

#[tokio::test]
async fn failed_publication_stops_writes_until_primary_recovery_confirms_the_group() {
	let dir = tempfile::tempdir().unwrap();
	let root = dir.path();
	let archive = root.join("archive");
	let opts = options(&root.join("live")).with_wal_archive(&archive);
	let db = TreeBuilder::with_options(opts.clone()).build().unwrap();
	let first = archive.join("00000000000000000000.skwal");
	std::fs::write(&first, b"do not replace").unwrap();
	let mut t = db.begin().unwrap();
	t.set(b"candidate", b"value").unwrap();
	assert!(matches!(t.commit().await, Err(surrealkv::Error::DatabaseStopped(_))));
	assert!(db.is_stopped());
	assert_eq!(db.visible_sequence(), 0);
	assert_eq!(std::fs::read(&first).unwrap(), b"do not replace");
	let mut next = db.begin().unwrap();
	next.set(b"later", b"never").unwrap();
	assert!(next.commit().await.is_err());
	db.close().await.unwrap();
	std::fs::remove_file(first).unwrap();
	let reopened = TreeBuilder::with_options(opts).build().unwrap();
	assert_eq!(reopened.visible_sequence(), 1);
	let copy = options(&root.join("copy"));
	recover_to(&archive, copy.clone(), 1).unwrap();
	let restored = TreeBuilder::with_options(copy).build().unwrap();
	for tree in [&reopened, &restored] {
		let t = tree.begin().unwrap();
		assert_eq!(t.get(b"candidate").unwrap().unwrap(), b"value");
		assert_eq!(t.get(b"later").unwrap(), None);
		tree.close().await.unwrap();
	}
}

fn copy_tree(from: &Path, to: &Path) {
	std::fs::create_dir(to).unwrap();
	for entry in std::fs::read_dir(from).unwrap() {
		let entry = entry.unwrap();
		let dest = to.join(entry.file_name());
		if entry.file_type().unwrap().is_dir() {
			copy_tree(&entry.path(), &dest);
		} else {
			std::fs::copy(entry.path(), dest).unwrap();
		}
	}
}

#[tokio::test]
async fn equal_length_forks_fail_for_sealed_and_pending_groups() {
	let root = tempfile::tempdir().unwrap();
	let path = |name| root.path().join(name);
	let a = options(&path("a")).with_wal_archive(path("archive-a"));
	let b = options(&path("b")).with_wal_archive(path("archive-b"));
	let db = TreeBuilder::with_options(a.clone()).build().unwrap();
	let mut txn = db.begin().unwrap();
	txn.set_at(b"k", b"common", 1).unwrap();
	txn.commit().await.unwrap();
	db.close().await.unwrap();
	copy_tree(&a.path, &b.path);
	copy_tree(&path("archive-a"), &path("archive-b"));
	for (opts, value) in [(a.clone(), 42), (b.clone(), 43)] {
		let db = TreeBuilder::with_options(opts).build().unwrap();
		let mut txn = db.begin().unwrap();
		txn.set_at(b"k", vec![value; 4096], 2).unwrap();
		txn.commit().await.unwrap();
		assert_eq!(db.visible_sequence(), 2);
		db.close().await.unwrap();
	}
	let wrong = a.clone().with_wal_archive(path("archive-b"));
	assert!(TreeBuilder::with_options(wrong.clone()).build().is_err());
	let pending = path("archive-b/PENDING");
	std::fs::rename(path("archive-b/00000000000000000001.skwal"), &pending).unwrap();
	assert!(TreeBuilder::with_options(wrong.clone()).build().is_err());
	assert!(pending.exists());
	// Identical final batches cannot hide an earlier fork. Also reject a
	// splice of two individually valid segments on independent restore.
	for opts in [a.clone(), b] {
		let db = TreeBuilder::with_options(opts).build().unwrap();
		let mut txn = db.begin().unwrap();
		txn.set_at(b"suffix", b"same", 3).unwrap();
		txn.commit().await.unwrap();
		db.close().await.unwrap();
	}
	assert!(TreeBuilder::with_options(wrong).build().is_err());
	let suffix = "00000000000000000002.skwal";
	std::fs::copy(path("archive-a").join(suffix), path("archive-b").join(suffix)).unwrap();
	assert!(recover_to(path("archive-b"), options(&path("spliced")), 3).is_err());
	assert!(!path("spliced").exists());
	let db = TreeBuilder::with_options(a).build().unwrap();
	assert_eq!(db.begin().unwrap().get(b"k").unwrap(), Some(vec![42; 4096]));
	db.close().await.unwrap();
}

#[tokio::test]
async fn restore_flushes_small_arenas_before_open_and_preserves_a_prefix() {
	let root = tempfile::tempdir().unwrap();
	let archive = root.path().join("archive");
	let db =
		TreeBuilder::with_options(options(&root.path().join("live")).with_wal_archive(&archive))
			.build()
			.unwrap();
	let value = |i: u8| {
		let len = if i == 15 {
			32_000
		} else {
			1024
		};
		vec![i; len]
	};
	for i in 0..32u8 {
		let mut txn = db.begin().unwrap();
		txn.set_at(&[i], value(i), 10).unwrap();
		txn.set_at(b"k", vec![i], 20 + u64::from(i)).unwrap();
		txn.commit().await.unwrap();
	}
	db.close().await.unwrap();
	let out = options(&root.path().join("restored")).with_max_memtable_size(4096);
	recover_to(&archive, out.clone(), 60).unwrap();
	assert!(std::fs::read_dir(out.path.join("sstables")).unwrap().count() > 2);
	assert_eq!(std::fs::read_dir(out.path.join("vlog")).unwrap().count(), 0);
	let db = TreeBuilder::with_options(out.clone()).build().unwrap();
	assert_eq!(db.recovery_report().records_replayed, 0);
	assert_eq!(db.visible_sequence(), 60);
	let txn = db.begin().unwrap();
	for i in 0..32u8 {
		let expected = (i < 30).then(|| value(i));
		assert_eq!(txn.get(&[i]).unwrap(), expected);
	}
	assert_eq!(txn.get(b"k").unwrap(), Some(vec![29]));
	assert_eq!(txn.get_at(b"k", 25).unwrap(), Some(vec![5]));
	drop(txn);
	let mut next = db.begin().unwrap();
	next.set(b"continued", vec![7; 128]).unwrap();
	next.commit().await.unwrap();
	assert_eq!(db.visible_sequence(), 61);
	db.close().await.unwrap();
	let db = TreeBuilder::with_options(out).build().unwrap();
	let txn = db.begin().unwrap();
	assert_eq!(txn.get(b"continued").unwrap(), Some(vec![7; 128]));
	assert_eq!(txn.get(&[15]).unwrap(), Some(value(15)));
	drop(txn);
	db.close().await.unwrap();

	// A bad digest with a valid CRC after many flushes must not publish
	// even the earlier tables, or leave them behind in staging.
	let last = archive.join("00000000000000000058.skwal");
	let mut bytes = std::fs::read(&last).unwrap();
	bytes.truncate(bytes.len() - 4);
	*bytes.last_mut().unwrap() ^= 1;
	bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
	std::fs::write(last, bytes).unwrap();
	let bad = options(&root.path().join("bad")).with_max_memtable_size(4096);
	assert!(recover_to(&archive, bad.clone(), 60).is_err());
	assert!(!bad.path.exists());
	assert!(!std::fs::read_dir(root.path()).unwrap().any(|e| e
		.unwrap()
		.file_name()
		.to_string_lossy()
		.starts_with(".skv-restore-")));
}

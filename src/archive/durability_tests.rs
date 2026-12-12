#![allow(clippy::disallowed_methods, reason = "native directory sync fixtures")]

use super::*;
use crate::test::fs_probe::{Call, ProbeFs, Verdict};
use crate::FileSystem;

#[test]
fn retry_syncs_existing_ancestors_after_failure() {
	let root = tempfile::tempdir().unwrap();
	let root = root.path().canonicalize().unwrap();
	let middle = root.join("a/b");
	let leaf = middle.join("c/d");
	let (probe, _) = ProbeFs::wrap(&FileSystem::std());
	let fail = middle.clone();
	probe.before(move |call| match call {
		Call::SyncDir(path) if path == &fail => Verdict::Fail(std::io::Error::other("sync")),
		_ => Verdict::Go,
	});
	assert!(create_durable_dir(&*probe, &leaf).is_err());
	assert!(leaf.is_dir());
	probe.clear_hooks();
	let start = crate::lsm::SYNCED_DIRECTORIES.lock().len();
	create_durable_dir(&*probe, &leaf).unwrap();
	let synced = crate::lsm::SYNCED_DIRECTORIES.lock();
	let mut observed = synced[start..].iter();
	for dir in leaf.ancestors() {
		assert!(observed.any(|p| p == dir), "missing {}", dir.display());
	}
}

#[test]
fn concurrent_creators_each_persist_the_shared_parent() {
	let root = tempfile::tempdir().unwrap();
	let root = root.path().canonicalize().unwrap();
	let shared = root.join("missing/shared");
	let barrier = std::sync::Barrier::new(2);
	std::thread::scope(|scope| {
		for name in ["one", "two"] {
			let leaf = shared.join(name);
			let barrier = &barrier;
			scope.spawn(move || {
				barrier.wait();
				create_durable_dir(&*FileSystem::std().0, &leaf).unwrap();
			});
		}
	});
	let synced = crate::lsm::SYNCED_DIRECTORIES.lock();
	for dir in [shared, root.join("missing"), root] {
		assert_eq!(synced.iter().filter(|p| **p == dir).count(), 2);
	}
}

#[test]
fn required_directory_errors_propagate() {
	let root = tempfile::tempdir().unwrap();
	let path = root.path().join("missing");
	assert_eq!(
		crate::lsm::fsync_directory(&path).unwrap_err().kind(),
		std::io::ErrorKind::NotFound
	);
	std::fs::write(&path, []).unwrap();
	assert!(crate::lsm::fsync_directory(path).is_err());
}

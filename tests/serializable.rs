#![cfg(not(target_arch = "wasm32"))]

use surrealkv::{Error, IsolationLevel, LSMIterator, Mode, Options, Tree, TreeBuilder};
use tempfile::TempDir;

fn store() -> (Tree, TempDir) {
	let dir = tempfile::tempdir().unwrap();
	let opts = Options::default()
		.with_path(dir.path().into())
		.with_isolation_level(IsolationLevel::Serializable)
		.with_versioning(true, 0);
	(TreeBuilder::with_options(opts).build().unwrap(), dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_skew_and_empty_predicates_have_one_winner() {
	let (db, _dir) = store();
	for i in 0..32u8 {
		let mut a = db.begin().unwrap();
		let mut b = db.begin().unwrap();
		let x = [i, 1];
		let y = [i, 2];
		if i % 2 == 0 {
			assert_eq!(a.get(&x).unwrap(), None);
			assert_eq!(b.get_async(&y).await.unwrap(), None);
		} else {
			assert!(!a.scan(&x..=&y).unwrap().seek_first().unwrap());
			assert!(!b.scan(&x..=&y).unwrap().seek_last().unwrap());
		}
		a.set(&y, b"a").unwrap();
		b.set(&x, b"b").unwrap();
		let gate = std::sync::Arc::new(tokio::sync::Barrier::new(2));
		let run = |mut t: surrealkv::Transaction| {
			let gate = gate.clone();
			tokio::spawn(async move {
				gate.wait().await;
				t.commit().await
			})
		};
		let (a, b) = tokio::join!(run(a), run(b));
		assert!(matches!(
			(a.unwrap(), b.unwrap()),
			(Ok(()), Err(Error::TransactionWriteConflict))
				| (Err(Error::TransactionWriteConflict), Ok(()))
		));
	}
	db.close().await.unwrap();
}

#[tokio::test]
async fn predicate_edges_and_covering_range_deletes() {
	let (db, _dir) = store();
	for (lo, hi, conflict) in
		[("a", "c", false), ("a", "d", true), ("c", "f", true), ("e", "g", false), ("d", "g", true)]
	{
		let mut t = db.begin().unwrap();
		drop(t.range(b"c", b"e").unwrap());
		t.set(b"other", b"1").unwrap();
		let mut writer = db.begin_with_mode(Mode::WriteOnly).unwrap();
		writer.delete_range(lo.as_bytes(), hi.as_bytes()).unwrap();
		writer.commit().await.unwrap();
		let result = t.commit().await;
		if conflict {
			assert!(matches!(result, Err(Error::TransactionWriteConflict)));
		} else {
			result.unwrap();
		}
	}
	db.close().await.unwrap();
}

#[tokio::test]
async fn every_read_path_and_savepoint_survives_until_validation() {
	let (db, _dir) = store();
	for path in 0..10 {
		let mut t = db.begin().unwrap();
		t.set_savepoint().unwrap();
		match path {
			0 => drop(t.get_many(&[b"x", b"m"]).unwrap()),
			1 => t.get_with(b"m", |_| ()).unwrap(),
			2 => drop(t.get_at(b"m", 100).unwrap()),
			3 => drop(t.get_many_at(&[b"m"], 100).unwrap()),
			4 => drop(t.history(b"d", b"n").unwrap()),
			5 => drop(t.iter().unwrap()),
			6 => drop(t.scan(..=b"m").unwrap()),
			7 => drop(t.scan(b"m"..).unwrap()),
			8 => drop(t.get_async(b"m").await.unwrap()),
			_ => drop(t.get_for_update(b"m").unwrap()),
		}
		t.rollback_to_savepoint().unwrap();
		let mut writer = db.begin().unwrap();
		if path == 9 {
			writer.delete_range(b"a", b"z").unwrap();
		} else {
			writer.set_at(b"m", b"value", 1).unwrap();
		}
		writer.commit().await.unwrap();
		t.set(b"outside", b"value").unwrap();
		assert!(matches!(t.commit().await, Err(Error::TransactionWriteConflict)), "{path}");
	}
	db.close().await.unwrap();
}

#[tokio::test]
async fn stale_scan_after_retirement_and_disjoint_writes() {
	let (db, _dir) = store();
	let mut reader = db.begin().unwrap();
	let mut disjoint = db.begin().unwrap();
	drop(reader.range(b"b", b"d").unwrap());
	drop(disjoint.range(b"a", b"b").unwrap());
	for i in 0..256u32 {
		let mut writer = db.begin().unwrap();
		writer.set(b"b", i.to_be_bytes().to_vec()).unwrap();
		writer.commit().await.unwrap();
	}
	disjoint.set(b"q", b"ok").unwrap();
	disjoint.commit().await.unwrap();
	assert!(matches!(reader.commit().await, Err(Error::TransactionWriteConflict)));
	let mut deletion = db.begin_with_mode(Mode::WriteOnly).unwrap();
	deletion.delete_range(b"a", b"z").unwrap();
	let mut writer = db.begin().unwrap();
	writer.set(b"m", b"insert").unwrap();
	writer.commit().await.unwrap();
	assert!(matches!(deletion.commit().await, Err(Error::TransactionWriteConflict)));
	db.close().await.unwrap();
}

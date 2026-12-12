//! Predicate validation shares the point index's ring order and retirement pin.
//! A scan only needs writers after its window. Point-only transactions consult
//! only range tombstones here and keep using the hash index for point conflicts.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

use super::queue::CommitEntry;
use crate::batch::Batch;
use crate::{InternalKeyKind, Key};

#[derive(Default, Debug)]
pub(crate) struct Reads {
	pub points: BTreeSet<Key>,
	pub ranges: BTreeSet<Span>,
}

#[derive(Clone, Debug, Ord, PartialOrd, PartialEq, Eq)]
pub(crate) struct Span(pub Option<Key>, pub Option<Key>);

impl Span {
	fn contains(&self, key: &Key) -> bool {
		self.0.as_ref().is_none_or(|lo| lo <= key) && self.1.as_ref().is_none_or(|hi| key < hi)
	}

	fn overlaps(&self, other: &Self) -> bool {
		self.0.as_ref().zip(other.1.as_ref()).is_none_or(|(a, b)| a < b)
			&& other.0.as_ref().zip(self.1.as_ref()).is_none_or(|(a, b)| a < b)
	}

	fn hits(&self, keys: &[Key]) -> bool {
		let first = self.0.as_ref().map_or(0, |lo| keys.partition_point(|k| k < lo));
		keys.get(first).is_some_and(|k| self.contains(k))
	}
}

pub(crate) fn tombstones(batch: &Batch) -> Vec<Span> {
	batch
		.entries
		.iter()
		.filter(|e| e.kind == InternalKeyKind::RangeDelete)
		.map(|e| Span(Some(e.key.clone()), e.value.clone()))
		.collect()
}

#[derive(Default)]
pub(crate) struct Predicates {
	writers: VecDeque<Arc<CommitEntry>>,
	deletes: VecDeque<(Arc<CommitEntry>, Span)>,
}

impl Predicates {
	// Called under the same lock that assigns the sequence. No unclaimed
	// writer can be missed, even between claiming and publishing a ring slot.
	pub fn record(&mut self, writer: &Arc<CommitEntry>, deletes: Vec<Span>) {
		if !writer.keys().is_empty() {
			self.writers.push_back(Arc::clone(writer));
			self.deletes.extend(deletes.into_iter().map(|d| (Arc::clone(writer), d)));
		}
	}

	pub fn retire(&mut self, through: u64) {
		while self.writers.front().is_some_and(|w| w.seq() <= through) {
			self.writers.pop_front();
		}
		while self.deletes.front().is_some_and(|(w, _)| w.seq() <= through) {
			self.deletes.pop_front();
		}
	}

	pub fn conflicts(&self, entry: &CommitEntry, start: u64, window: u64, reads: &Reads) -> bool {
		let unseen = |w: &CommitEntry| w.seq() < entry.seq() && !w.is_ignorable_at(start);
		if self.deletes.iter().rev().take_while(|(w, _)| w.seq() > window).any(|(w, d)| {
			unseen(w)
				&& (d.hits(entry.keys())
					|| reads.points.iter().any(|k| d.contains(k))
					|| reads.ranges.iter().any(|r| r.overlaps(d)))
		}) {
			return true;
		}
		!reads.ranges.is_empty()
			&& self
				.writers
				.iter()
				.rev()
				.take_while(|w| w.seq() > window)
				.any(|w| unseen(w) && reads.ranges.iter().any(|r| r.hits(w.keys())))
	}
}

#[cfg(test)]
mod tests {
	use proptest::prelude::*;

	use super::*;

	proptest! {
		#[test]
		fn interval_search_matches_enumeration(mut keys in prop::collection::vec(any::<u8>(),0..256),
			a in any::<u8>(), b in any::<u8>(), c in any::<u8>(), d in any::<u8>()) {
			keys.sort();
			let span = |x: u8, y: u8| Span(Some(vec![x.min(y)]), Some(vec![x.max(y)]));
			let first = span(a,b);
			let range = a.min(b)..a.max(b);
			let other = c.min(d)..c.max(d);
			let sorted: Vec<_> = keys.iter().map(|k| vec![*k]).collect();
			prop_assert_eq!(first.hits(&sorted), keys.iter().any(|k| range.contains(k)));
			if a != b && c != d {
				prop_assert_eq!(first.overlaps(&span(c,d)), range.into_iter().any(|k| other.contains(&k)));
			}
		}
	}
}

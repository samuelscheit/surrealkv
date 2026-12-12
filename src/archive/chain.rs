//! The primary stores its own chain record. The WAL, never the archive,
//! chooses which of the staged batch boundaries survived an interrupted sync.

use std::io::{BufReader, Read};
use std::path::Path;

use sha2::{Digest, Sha256};

use super::{identity, invalid, seal, ID_LEN};
use crate::batch::Batch;
use crate::vfs::{Fs, FsCursor};
use crate::{Error, Options, Result};

const DIGEST_LEN: usize = 32;
const BOUNDARY_LEN: usize = 8 + DIGEST_LEN;

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(super) struct Boundary {
	pub seq: u64,
	pub digest: [u8; DIGEST_LEN],
}

impl Boundary {
	pub fn checkpoint(self, id: &[u8]) -> super::ArchiveCheckpoint {
		super::ArchiveCheckpoint {
			timeline_id: id.try_into().expect("validated archive identity"),
			seq: self.seq,
			chain_digest: self.digest,
		}
	}

	pub fn advance(self, batch: &Batch, raw: &[u8]) -> Result<Self> {
		if batch.is_empty() || batch.starting_seq_num <= self.seq {
			return Err(invalid("invalid batch order"));
		}
		let seq = batch
			.starting_seq_num
			.checked_add(u64::from(batch.count()) - 1)
			.ok_or(Error::InvalidBatchRecord)?;
		let digest = Sha256::new().chain_update(self.digest).chain_update(raw).finalize().into();
		Ok(Self {
			seq,
			digest,
		})
	}

	pub fn append(self, bytes: &mut Vec<u8>) {
		bytes.extend_from_slice(&self.seq.to_le_bytes());
		bytes.extend_from_slice(&self.digest);
	}

	pub fn header(self, id: &[u8]) -> Vec<u8> {
		let mut bytes = id.to_vec();
		self.append(&mut bytes);
		bytes
	}

	pub fn confirm(self, fs: &dyn Fs, path: &Path, id: &[u8]) -> Result<()> {
		let mut bytes = self.header(id);
		seal(&mut bytes);
		fs.replace_atomic(path, &bytes)
	}
}

pub(super) fn primary(opts: &Options, data: &[u8], visible: u64) -> Result<(Vec<u8>, Boundary)> {
	let (body, crc) = data.split_at(data.len().saturating_sub(4));
	if crc != crc32fast::hash(body).to_le_bytes() {
		return Err(invalid("primary chain checksum mismatch"));
	}
	let (id, entries) =
		body.split_at_checked(ID_LEN).ok_or_else(|| invalid("missing primary identity"))?;
	let id = identity(opts, id.to_vec())?;
	if entries.len() % BOUNDARY_LEN != 0 {
		return Err(invalid("truncated primary chain"));
	}
	for entry in entries.chunks_exact(BOUNDARY_LEN) {
		let seq = u64::from_le_bytes(entry[..8].try_into().unwrap());
		if seq == visible {
			return Ok((
				id,
				Boundary {
					seq,
					digest: entry[8..].try_into().unwrap(),
				},
			));
		}
	}
	Err(invalid("recovered sequence absent from primary chain"))
}

// Stream one batch at a time, even when the source's group size is much
// larger than the restore arena. Callers must keep all effects private until
// the entire segment, including the suffix beyond a target, verifies.
pub(super) fn visit(
	fs: &dyn Fs,
	path: &Path,
	id: &[u8],
	previous: Boundary,
	mut record: impl FnMut(Boundary, Batch, &[u8]) -> Result<()>,
) -> Result<Boundary> {
	let file = fs.open_read(path)?;
	let expected = previous.header(id);
	let mut remaining = file
		.len()?
		.checked_sub((expected.len() + DIGEST_LEN + 4) as u64)
		.ok_or_else(|| invalid("truncated segment"))?;
	let mut reader = BufReader::new(FsCursor::new(file));
	let mut header = vec![0; expected.len()];
	reader.read_exact(&mut header)?;
	if header != expected {
		return Err(invalid("wrong timeline or predecessor"));
	}
	let mut crc = crc32fast::Hasher::new();
	crc.update(&header);
	let mut end = previous;
	while remaining != 0 {
		let mut len = [0; 4];
		reader.read_exact(&mut len)?;
		let size = u32::from_le_bytes(len);
		remaining = remaining.checked_sub(4 + u64::from(size)).ok_or(Error::InvalidBatchRecord)?;
		let mut raw = vec![0; size as usize];
		reader.read_exact(&mut raw)?;
		crc.update(&len);
		crc.update(&raw);
		let batch = Batch::decode(&raw)?;
		if (end != previous && end.seq.checked_add(1) != Some(batch.starting_seq_num))
			|| batch.value_pointers().next().is_some()
		{
			return Err(invalid("invalid batch order or external value"));
		}
		end = end.advance(&batch, &raw)?;
		record(end, batch, &raw)?;
	}
	let mut digest = [0; DIGEST_LEN];
	reader.read_exact(&mut digest)?;
	crc.update(&digest);
	let mut checksum = [0; 4];
	reader.read_exact(&mut checksum)?;
	if end == previous || digest != end.digest || checksum != crc.finalize().to_le_bytes() {
		return Err(invalid("empty segment or chain checksum mismatch"));
	}
	Ok(end)
}

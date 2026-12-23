// SPDX-License-Identifier: AGPL-3.0-or-later
//! Teamtype 0.9.3 writes one Automerge snapshot followed by change chunks.
//! Applying all changes at once expands the entire tail into individual ops.
use std::io::{Read, Take};

use anyhow::{Context, Result, ensure};
use automerge::{AutoCommit, Change};

// A single change is indivisible. Keep it on its own if it exceeds a budget.
const BATCH_OPS: usize = 384 * 1024;
const BATCH_BYTES: usize = 1024 * 1024;
const BATCH_CHANGES: usize = 256;

// Read only the framing defined in automerge 0.8 storage/chunk.rs. The library
// still decodes and validates the snapshot and every individual change.
fn chunk<R: Read>(input: &mut Take<R>) -> Result<Vec<u8>> {
    let mut frame = vec![0; 9];
    input
        .read_exact(&mut frame)
        .context("short Automerge header")?;
    ensure!(
        frame[..4] == [0x85, 0x6f, 0x4a, 0x83],
        "invalid Automerge header"
    );
    let mut len = 0u64;
    for shift in (0..=63).step_by(7) {
        let mut byte = [0];
        input.read_exact(&mut byte)?;
        let b = byte[0];
        ensure!(shift < 63 || b <= 1, "overflow in Automerge chunk length");
        frame.push(b);
        len |= u64::from(b & 127) << shift;
        if b & 128 == 0 {
            break;
        }
    }
    ensure!(len <= input.limit(), "truncated Automerge chunk");
    let start = frame.len();
    let size = usize::try_from(len)?;
    frame.try_reserve_exact(size)?;
    frame.resize(start + size, 0);
    input.read_exact(&mut frame[start..])?;
    Ok(frame)
}

pub(crate) fn load(reader: impl Read, len: u64) -> Result<AutoCommit> {
    let mut input = reader.take(len);
    let first = chunk(&mut input)?;
    ensure!(first[8] == 0, "expected a Teamtype snapshot");
    let mut doc = AutoCommit::load(&first)?;
    drop(first);
    let replayed = apply(&mut doc, input)?;
    if replayed >= BATCH_OPS {
        // Applying many changes fragments Automerge's in-memory columns.
        // Drop that representation before allocating a compact one. Nothing
        // on disk is replaced until the actor has reconciled offline edits.
        let heads = doc.get_heads();
        let bytes = doc.save();
        drop(doc);
        doc = AutoCommit::load(&bytes)?;
        ensure!(
            heads == doc.get_heads(),
            "history changed during compaction"
        );
    }
    Ok(doc)
}

pub(crate) fn replay(doc: &mut AutoCommit, bytes: &[u8]) -> Result<()> {
    apply(doc, bytes.take(bytes.len() as u64))?;
    Ok(())
}

fn apply<R: Read>(doc: &mut AutoCommit, mut input: Take<R>) -> Result<usize> {
    let mut batch = Vec::new();
    let mut total = 0usize;
    let (mut ops, mut bytes) = (0usize, 0usize);
    while input.limit() != 0 {
        let frame = chunk(&mut input)?;
        let change = Change::try_from(frame.as_slice())?;
        // Change::try_from parses the columns but leaves the checksum to its caller.
        // For a compressed change the checksum also covers the uncompressed form.
        ensure!(
            change.hash().0[..4] == frame[4..8],
            "bad Automerge change checksum"
        );
        drop(frame);
        let size = change.raw_bytes().len();
        if !batch.is_empty()
            && (ops.saturating_add(change.len()) > BATCH_OPS
                || bytes.saturating_add(size) > BATCH_BYTES
                || batch.len() >= BATCH_CHANGES)
        {
            doc.apply_changes(std::mem::take(&mut batch))?;
            ops = 0;
            bytes = 0;
        }
        ops += change.len();
        total = total.saturating_add(change.len());
        bytes += size;
        batch.push(change);
    }
    if !batch.is_empty() {
        doc.apply_changes(batch)?;
    }
    ensure!(
        doc.get_missing_deps(&[]).is_empty(),
        "incomplete Teamtype history"
    );
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use automerge::{ROOT, ReadDoc, transaction::Transactable};

    #[test]
    fn batched_replay_preserves_heads_and_concurrent_edits() {
        let mut original = AutoCommit::new();
        original.put(ROOT, "first", "start").unwrap();
        let mut stream = original.save();
        let mut other = original.fork();
        for i in 0..BATCH_CHANGES + 2 {
            original.put(ROOT, "number", i as u64).unwrap();
            stream.extend(original.save_incremental());
        }
        other.put(ROOT, "second", "offline".repeat(1000)).unwrap();
        let mut change = other.get_last_local_change().unwrap();
        stream.extend_from_slice(&change.bytes());
        let mut expected = AutoCommit::load(&stream).unwrap();
        let mut restored = load(stream.as_slice(), stream.len() as u64).unwrap();
        assert_eq!(expected.get_heads(), restored.get_heads());
        assert_eq!(restored.get_heads().len(), 2);
        assert_eq!(
            restored.get(ROOT, "second").unwrap(),
            other.get(ROOT, "second").unwrap()
        );
        assert_eq!(restored.stats().num_changes, expected.stats().num_changes);
    }

    #[test]
    fn corrupt_history_never_loads_as_a_shorter_document() {
        let mut doc = AutoCommit::new();
        doc.put(ROOT, "x", 1).unwrap();
        let mut data = doc.save();
        let offset = data.len();
        doc.put(ROOT, "x", 2).unwrap();
        data.extend(doc.save_incremental());
        for n in [0, 8, offset + 1, offset + 9, data.len() - 1] {
            assert!(load(&data[..n], n as u64).is_err());
        }
        data[offset + 4] ^= 1;
        assert!(load(data.as_slice(), data.len() as u64).is_err());
        data.truncate(offset + 9);
        data.extend_from_slice(&[255; 10]);
        assert!(load(data.as_slice(), data.len() as u64).is_err());
    }
}

// SPDX-License-Identifier: AGPL-3.0-or-later
//! Single-writer redo log for the document actor. The upstream `doc` stays an
//! ordinary Automerge snapshot followed by original incremental changes.
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, ensure};
use automerge::ChangeHash;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::time::{Duration, Instant};

use crate::document::{Content, Document};
use crate::history;
use crate::path::RelativePath;
use crate::sandbox::check_inside_base_dir_and_canonicalize;
#[cfg(windows)]
use crate::windows::replace;
#[cfg(unix)]
use std::fs::rename as replace;

type Hash = [u8; 32];
fn hash(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}

fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    // Windows has no directory fsync. We flush each file and use write-through renames instead.
    #[cfg(windows)]
    ensure!(path.is_dir(), "missing transaction directory");
    Ok(())
}

fn ensure_parent(dir: &Path) -> Result<()> {
    if !dir.try_exists()? {
        let parent = dir.parent().context("missing directory parent")?;
        ensure_parent(parent)?;
        fs::create_dir(dir)?;
        sync_dir(parent)?;
    }
    Ok(())
}

pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path.parent().context("missing parent")?;
    let mut tmp = NamedTempFile::new_in(dir)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    #[cfg(unix)]
    tmp.persist(path)?;
    #[cfg(windows)]
    {
        let (file, source) = tmp.keep()?;
        drop(file);
        if let Err(error) = replace(&source, path) {
            let _ = fs::remove_file(&source);
            return Err(error.into());
        }
    }
    sync_dir(dir)
}

fn disk(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn bytes(content: &Content) -> &[u8] {
    match content {
        Content::String(s) => s.as_bytes(),
        Content::Bytes(b) => b,
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub(crate) struct Receipt {
    key: Hash,
    fingerprint: Hash,
}

impl Receipt {
    pub fn new(key: &str, request: &[u8]) -> Self {
        Self {
            key: hash(key.as_bytes()),
            fingerprint: hash(request),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct FileUpdate {
    path: RelativePath,
    before: Option<Hash>,
    after: Option<Hash>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Commit {
    offset: u64,
    tail: Hash,
    changes: Vec<u8>,
    // Edits made to uninstalled files while stopped form a separate branch.
    // A second interruption must preserve that branch as the next preimage.
    offline: Vec<u8>,
    files: Vec<FileUpdate>,
    receipt: Option<Receipt>,
    stage: String,
}

pub(crate) struct Store {
    base: PathBuf,
    dir: PathBuf,
    _lock: File,
    receipts: HashMap<Hash, Hash>,
    unsnapshotted_bytes: usize,
    unsnapshotted_commits: usize,
    snapshot_due: Option<Instant>,
}

const SNAPSHOT_BYTES: usize = 1024 * 1024;
const SNAPSHOT_COMMITS: usize = 512;
const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(10 * 60);
const SNAPSHOT_DELAY: Duration = Duration::from_secs(1);

impl Store {
    pub fn open(base: &Path) -> Result<Self> {
        let base = base.canonicalize()?;
        let dir = base.join(".teamtype");
        ensure!(dir.canonicalize()? == dir, "invalid Teamtype directory");
        #[cfg(unix)]
        let lock = File::open(&dir)?;
        #[cfg(windows)]
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("writer.lock"))?;
        lock.try_lock()
            .context("another Teamtype daemon owns the project")?;
        let mut store = Self {
            base,
            dir,
            _lock: lock,
            receipts: HashMap::new(),
            unsnapshotted_bytes: 0,
            unsnapshotted_commits: 0,
            snapshot_due: None,
        };
        for name in ["doc", "pending-v1", "receipts-v1"] {
            ensure!(
                !store.dir.join(name).is_symlink(),
                "symlink in Teamtype storage"
            );
        }
        if let Some(raw) = disk(&store.dir.join("pending-v1"))? {
            ensure!(
                raw.len() >= 32 && hash(&raw[32..]) == raw[..32],
                "invalid pending commit"
            );
            let tx: Commit = postcard::from_bytes(&raw[32..])?;
            drop(raw);
            ensure!(
                tx.stage.starts_with("share-stage-") && !tx.stage.contains(['/', '\\', ':']),
                "invalid stage"
            );
            store.install(&tx, true)?;
        }
        // The compact receipt index is local to this project and is never sent
        // to peers. One 64-byte entry per keyed edit, no per-keystroke files.
        let index = store.dir.join("receipts-v1");
        if index.try_exists()? {
            let mut reader = BufReader::new(File::open(index)?);
            let len = reader.get_ref().metadata()?.len();
            ensure!(len % 64 == 0, "truncated operation index");
            store.receipts.try_reserve(usize::try_from(len / 64)?)?;
            let mut pair = [0; 64];
            for _ in 0..len / 64 {
                reader.read_exact(&mut pair)?;
                store
                    .receipts
                    .insert(pair[..32].try_into()?, pair[32..].try_into()?);
            }
        }
        Ok(store)
    }

    pub fn load(&self) -> Result<Document> {
        let file = File::open(self.dir.join("doc"))?;
        let size = file.metadata()?.len();
        Ok(Document::from_doc(history::load(
            BufReader::new(file),
            size,
        )?))
    }

    pub fn checkpoint(&mut self, doc: &mut Document) -> Result<()> {
        ensure!(
            !self.dir.join("pending-v1").try_exists()?,
            "cannot checkpoint a pending transaction"
        );
        atomic_write(&self.dir.join("doc"), &doc.save())?;
        self.unsnapshotted_bytes = 0;
        self.unsnapshotted_commits = 0;
        self.snapshot_due = None;
        Ok(())
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.snapshot_due
    }

    // Incremental commits have already been fsynced. Snapshot failure leaves
    // the existing history usable, including the last completed transaction.
    pub fn checkpoint_if_dirty(&mut self, doc: &mut Document) {
        if self.snapshot_due.is_none() {
            return;
        }
        if let Err(e) = self.checkpoint(doc) {
            tracing::warn!("Could not compact Teamtype history: {e:#}");
            self.snapshot_due = Some(Instant::now() + Duration::from_secs(60));
            self.unsnapshotted_bytes = 0;
            self.unsnapshotted_commits = 0;
        }
    }

    pub fn accepted(&self, receipt: &Receipt) -> Result<bool> {
        let Some(stored) = self.receipts.get(&receipt.key) else {
            return Ok(false);
        };
        ensure!(
            *stored == receipt.fingerprint,
            "operation ID reused with a different request"
        );
        Ok(true)
    }

    fn append_receipt(&self, receipt: &Receipt) -> Result<()> {
        let path = self.dir.join("receipts-v1");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .read(true)
            .open(&path)?;
        let end = file.metadata()?.len();
        let mut record = [0; 64];
        record[..32].copy_from_slice(&receipt.key);
        record[32..].copy_from_slice(&receipt.fingerprint);
        if end > 0 {
            let offset = (end - 1) / 64 * 64;
            file.seek(SeekFrom::Start(offset))?;
            let mut last = Vec::new();
            file.read_to_end(&mut last)?;
            if last == record {
                file.sync_all()?;
                return Ok(());
            }
            if last.len() < 64 {
                ensure!(record.starts_with(&last), "invalid operation index suffix");
                file.seek(SeekFrom::Start(offset))?;
            }
        }
        file.write_all(&record)?;
        file.sync_all()?;
        if end < 64 {
            sync_dir(&self.dir)?;
        }
        Ok(())
    }

    fn target(&self, path: &RelativePath) -> Result<PathBuf> {
        ensure!(
            path.components().all(|c| matches!(c, Component::Normal(_)))
                && !path.as_os_str().is_empty(),
            "invalid project path"
        );
        #[cfg(windows)]
        path.validate_windows()?;
        let dest = check_inside_base_dir_and_canonicalize(&self.base, &self.base.join(path))?;
        ensure!(!dest.starts_with(&self.dir), "invalid project path");
        Ok(dest)
    }

    fn tail(&self, offset: u64) -> Result<Hash> {
        let mut file = File::open(self.dir.join("doc"))?;
        let n = offset.min(4096);
        file.seek(SeekFrom::Start(offset - n))?;
        let mut buf = vec![0; n as usize];
        file.read_exact(&mut buf)?;
        Ok(hash(&buf))
    }

    pub fn commit(
        &mut self,
        doc: &mut Document,
        paths: HashSet<RelativePath>,
        receipt: Option<Receipt>,
    ) -> Result<()> {
        let changes = doc.save_incremental();
        self.finish(doc, paths, changes, Vec::new(), receipt)
    }

    pub fn receive(
        &mut self,
        doc: &mut Document,
        paths: HashSet<RelativePath>,
        base: &[ChangeHash],
        unowned: &HashSet<RelativePath>,
    ) -> Result<()> {
        let changes = doc.save_incremental();
        let mut local = Vec::new();
        for path in unowned {
            if let Ok(before) = doc.file_content_at(path, base) {
                let actual = disk(&self.target(path)?)?;
                if actual.as_deref() != Some(before.as_bytes()) {
                    local.push((path.clone(), actual));
                }
            }
        }
        let mut offline = Vec::new();
        if !local.is_empty() {
            // The pre-sync state is already on disk. fork_at would expand every
            // historical operation in one batch, even for a one-character edit.
            let mut branch = self.load()?;
            ensure!(
                branch.get_heads() == base,
                "unexpected history during concurrent save"
            );
            doc.merge_disk(branch, local)?;
            offline = doc.save_incremental();
        }
        self.finish(doc, paths, changes, offline, None)
    }

    pub fn stage_empty(
        &self,
        doc: &mut Document,
        path: RelativePath,
        receipt: Receipt,
    ) -> Result<Commit> {
        let offset = fs::metadata(self.dir.join("doc"))?.len();
        let changes = doc.save_incremental();
        self.prepare(
            doc,
            HashSet::from([path]),
            changes,
            Vec::new(),
            offset,
            Some(receipt),
        )
    }

    fn finish(
        &mut self,
        doc: &Document,
        paths: HashSet<RelativePath>,
        changes: Vec<u8>,
        offline: Vec<u8>,
        receipt: Option<Receipt>,
    ) -> Result<()> {
        if changes.is_empty() && offline.is_empty() && paths.is_empty() && receipt.is_none() {
            return Ok(());
        }
        let offset = fs::metadata(self.dir.join("doc"))?.len();
        let tx = self.prepare(doc, paths, changes, offline, offset, receipt)?;
        self.complete(tx)
    }

    pub fn complete(&mut self, tx: Commit) -> Result<()> {
        self.install(&tx, false)?;
        let added = tx.changes.len() + tx.offline.len();
        if added > 0 {
            let now = Instant::now();
            self.unsnapshotted_bytes = self.unsnapshotted_bytes.saturating_add(added);
            self.unsnapshotted_commits += 1;
            let due = self.snapshot_due.get_or_insert(now + SNAPSHOT_INTERVAL);
            if self.unsnapshotted_bytes >= SNAPSHOT_BYTES
                || self.unsnapshotted_commits >= SNAPSHOT_COMMITS
            {
                *due = (*due).min(now + SNAPSHOT_DELAY);
            }
        }
        if let Some(r) = tx.receipt {
            self.receipts.insert(r.key, r.fingerprint);
        }
        Ok(())
    }

    fn prepare(
        &self,
        doc: &Document,
        paths: HashSet<RelativePath>,
        changes: Vec<u8>,
        offline: Vec<u8>,
        offset: u64,
        receipt: Option<Receipt>,
    ) -> Result<Commit> {
        let stage = tempfile::Builder::new()
            .prefix("share-stage-")
            .tempdir_in(&self.dir)?;
        let mut files = Vec::new();
        for path in paths {
            let dest = self.target(&path)?;
            let old = disk(&dest)?;
            let new = doc.current_file_content(&path).map(bytes);
            if old.as_deref() == new
                || (old.is_some() && new.is_some() && path.starts_with(".git/objects"))
            {
                continue;
            }
            let parent = dest.parent().context("missing parent")?;
            ensure_parent(parent)?;
            #[cfg(unix)]
            ensure!(
                parent.metadata()?.dev() == self.dir.metadata()?.dev(),
                "cross-device project file"
            );
            if let Some(data) = new {
                let mut out = File::create_new(stage.path().join(files.len().to_string()))?;
                if let Ok(metadata) = dest.metadata() {
                    out.set_permissions(metadata.permissions())?;
                }
                out.write_all(data)?;
                out.sync_all()?;
            }
            files.push(FileUpdate {
                path,
                before: old.as_deref().map(hash),
                after: new.map(hash),
            });
        }
        let tx = Commit {
            offset,
            tail: self.tail(offset)?,
            changes,
            offline,
            files,
            receipt,
            stage: stage
                .path()
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned(),
        };
        sync_dir(stage.path())?;
        let _ = stage.keep();
        sync_dir(&self.dir)?;
        let mut record = postcard::to_extend(&tx, vec![0; 32])?;
        let checksum = hash(&record[32..]);
        record[..32].copy_from_slice(&checksum);
        // This rename publishes a complete redo record. No file or peer sees
        // the transaction until both this record and the staged files are durable.
        atomic_write(&self.dir.join("pending-v1"), &record)?;
        Ok(tx)
    }

    fn install(&self, tx: &Commit, recovery: bool) -> Result<()> {
        let stage = self.dir.join(&tx.stage);
        ensure!(
            stage.is_dir() && !stage.is_symlink() && tx.tail == self.tail(tx.offset)?,
            "pending transaction belongs to a different history"
        );
        let mut changed = Vec::new();
        for (i, update) in tx.files.iter().enumerate() {
            let temp = stage.join(i.to_string());
            // A rename consumes an insertion's stage or creates a deletion's
            // tombstone. It is also evidence of which version was on disk.
            let dest = self.target(&update.path)?;
            if temp.try_exists()? != update.after.is_some() {
                if recovery && dest.parent().unwrap().is_dir() {
                    sync_dir(dest.parent().unwrap())?;
                }
                continue;
            }
            let current = disk(&dest)?;
            let digest = current.as_deref().map(hash);
            if digest != update.before && digest != update.after {
                ensure!(
                    recovery,
                    "file changed during installation, recover from journal"
                );
                changed.push((update.path.clone(), current));
                continue;
            }
            if let Some(expected) = update.after {
                if digest == update.after {
                    // A participating editor saved this version after journal sync.
                    OpenOptions::new()
                        .read(true)
                        .write(cfg!(windows))
                        .open(&dest)?
                        .sync_all()?;
                    sync_dir(dest.parent().unwrap())?;
                    fs::remove_file(&temp)?;
                    sync_dir(&stage)?;
                    continue;
                }
                if recovery {
                    ensure!(hash(&fs::read(&temp)?) == expected, "invalid staged file");
                }
                ensure_parent(dest.parent().unwrap())?;
                replace(&temp, &dest)?;
            } else if current.is_some() {
                replace(&dest, &temp)?;
            } else {
                // Already deleted externally. Mark it installed before appending history.
                File::create_new(&temp)?.sync_all()?;
                sync_dir(&stage)?;
                continue;
            }
            sync_dir(dest.parent().unwrap())?;
            sync_dir(&stage)?;
        }
        if recovery {
            sync_dir(&stage)?;
        }
        if !changed.is_empty() {
            // A genuine offline edit to an uninstalled file was based on the
            // pre-commit document. Import it there, then merge the original IDs.
            let next = self.merge_offline(tx, changed)?;
            fs::remove_dir_all(stage)?;
            return self.install(&next, false);
        }
        // A short append is recoverable. Never truncate a different history.
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.dir.join("doc"))?;
        ensure!(
            file.metadata()?.len() >= tx.offset,
            "incomplete base document"
        );
        file.seek(SeekFrom::Start(tx.offset))?;
        let mut suffix = Vec::new();
        file.read_to_end(&mut suffix)?;
        let first = suffix.len().min(tx.changes.len());
        ensure!(
            tx.changes.starts_with(&suffix[..first]) && tx.offline.starts_with(&suffix[first..]),
            "unexpected document suffix"
        );
        file.write_all(&tx.changes[first..])?;
        file.write_all(&tx.offline[suffix.len() - first..])?;
        file.sync_all()?;
        if let Some(receipt) = &tx.receipt {
            self.append_receipt(receipt)?;
        }
        fs::remove_file(self.dir.join("pending-v1"))?;
        sync_dir(&self.dir)?;
        fs::remove_dir_all(stage)?;
        Ok(())
    }

    fn merge_offline(
        &self,
        tx: &Commit,
        changed: Vec<(RelativePath, Option<Vec<u8>>)>,
    ) -> Result<Commit> {
        let file = File::open(self.dir.join("doc"))?;
        ensure!(
            file.metadata()?.len() == tx.offset,
            "unexpected history before projection"
        );
        let mut base = history::load(BufReader::new(file), tx.offset)?;
        history::replay(&mut base, &tx.offline)?;
        let mut doc = Document::from_doc(base);
        let heads = doc.get_heads();
        let mut paths = HashSet::new();
        for (path, data) in changed {
            doc.import_disk(&path, data);
            paths.insert(path);
        }
        let mut offline = tx.offline.clone();
        offline.extend(doc.replay(&tx.changes, &heads)?);
        self.prepare(
            &doc,
            paths,
            tx.changes.clone(),
            offline,
            tx.offset,
            tx.receipt.clone(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::{TempDir, tempdir};

    fn project() -> (TempDir, Store, Document, RelativePath) {
        let dir = tempdir().unwrap();
        fs::create_dir(dir.path().join(".teamtype")).unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        let file = RelativePath::new("paper.tex");
        let mut doc = Document::default();
        doc.update_text("base\n", &file);
        fs::write(dir.path().join(&file), "base\n").unwrap();
        store.checkpoint(&mut doc).unwrap();
        (dir, store, doc, file)
    }

    fn pending(store: &Store, doc: &mut Document, file: &RelativePath) -> Commit {
        let offset = store.dir.join("doc").metadata().unwrap().len();
        let changes = doc.save_incremental();
        store
            .prepare(
                doc,
                HashSet::from([file.clone()]),
                changes,
                Vec::new(),
                offset,
                Some(Receipt::new("op1", b"payload")),
            )
            .unwrap()
    }

    #[test]
    fn restart_each_side_of_file_and_history_write() {
        for phase in 0..=4 {
            let (dir, store, mut doc, file) = project();
            doc.update_text("base\nremote\n", &file);
            let tx = pending(&store, &mut doc, &file);
            let path = dir.path().join(&file);
            let history = store.dir.join("doc");
            if phase >= 1 {
                fs::rename(store.dir.join(&tx.stage).join("0"), &path).unwrap();
            }
            if phase >= 2 {
                let len = if phase == 2 {
                    tx.changes.len() / 2
                } else {
                    tx.changes.len()
                };
                OpenOptions::new()
                    .append(true)
                    .open(&history)
                    .unwrap()
                    .write_all(&tx.changes[..len])
                    .unwrap();
            }
            if phase == 4 {
                fs::write(&path, "base\nremote\noffline\n").unwrap();
            }
            drop(store);
            for _ in 0..2 {
                let recovered = Store::open(dir.path()).unwrap();
                let mut saved = Document::load(&fs::read(&history).unwrap());
                assert_eq!(saved.get_heads(), doc.get_heads());
                assert!(recovered.accepted(tx.receipt.as_ref().unwrap()).unwrap());
                assert!(
                    recovered
                        .accepted(&Receipt::new("op1", b"different"))
                        .is_err()
                );
                let disk_text = fs::read_to_string(&path).unwrap();
                saved.update_text(&disk_text, &file);
                assert_eq!(disk_text.matches("remote").count(), 1);
                assert_eq!(
                    disk_text.matches("offline").count(),
                    usize::from(phase == 4)
                );
            }
        }
    }

    #[test]
    fn preserve_offline_change_before_uninstalled_replacement() {
        let (dir, store, mut doc, file) = project();
        doc.update_text("base\nremote\n", &file);
        let tx = pending(&store, &mut doc, &file);
        fs::write(dir.path().join(&file), "offline\nbase\n").unwrap();
        drop(store);
        let recovered = Store::open(dir.path()).unwrap();
        let merged = Document::load(&fs::read(recovered.dir.join("doc")).unwrap());
        assert_eq!(
            merged.current_file_content(&file),
            Some(&Content::String("offline\nbase\nremote\n".into()))
        );
        assert_eq!(
            fs::read_to_string(dir.path().join(file)).unwrap(),
            "offline\nbase\nremote\n"
        );
        assert!(recovered.accepted(tx.receipt.as_ref().unwrap()).unwrap());
    }

    #[test]
    fn checkpoint_keeps_receipts_and_next_increment() {
        let (_dir, mut store, mut doc, file) = project();
        let receipt = Receipt::new("stable", b"first");
        doc.update_text("snapshot", &file);
        store
            .commit(
                &mut doc,
                HashSet::from([file.clone()]),
                Some(receipt.clone()),
            )
            .unwrap();
        let first = store.deadline().unwrap();
        let saved = fs::read(store.dir.join("doc")).unwrap();
        doc.update_text("next", &file);
        let tx = pending(&store, &mut doc, &file);
        assert!(store.checkpoint(&mut doc).is_err());
        assert_eq!(fs::read(store.dir.join("doc")).unwrap(), saved);
        store.complete(tx).unwrap();
        assert_eq!(store.deadline(), Some(first));
        store.checkpoint_if_dirty(&mut doc);
        assert!(store.deadline().is_none());
        let snapshot = fs::read(store.dir.join("doc")).unwrap();
        doc.update_text("after snapshot", &file);
        store
            .commit(&mut doc, HashSet::from([file.clone()]), None)
            .unwrap();
        let appended = fs::read(store.dir.join("doc")).unwrap();
        assert!(appended.starts_with(&snapshot) && appended.len() > snapshot.len());
        drop(store);
        let reopened = Store::open(_dir.path()).unwrap();
        assert!(reopened.accepted(&receipt).unwrap());
        assert_eq!(reopened.load().unwrap().get_heads(), doc.get_heads());
        assert_eq!(Document::load(&appended).get_heads(), doc.get_heads());
    }

    #[test]
    fn pending_watcher_edit_and_identical_concurrent_insert_are_both_kept() {
        let (dir, mut store, mut doc, file) = project();
        let base = doc.get_heads();
        doc.update_text("base\nrepeat\n", &file);
        let path = dir.path().join(&file);
        fs::write(&path, "base\nrepeat\n").unwrap();
        let paths = HashSet::from([file.clone()]);
        store
            .receive(&mut doc, paths.clone(), &base, &paths)
            .unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "base\nrepeat\nrepeat\n");
        let mut saved = Document::load(&fs::read(store.dir.join("doc")).unwrap());
        assert_eq!(saved.get_heads(), doc.get_heads());
        assert_eq!(saved.get_heads().len(), 2);
    }

    #[test]
    fn interrupted_offline_merge_and_receipt_append() {
        let (dir, store, mut doc, file) = project();
        doc.update_text("base\nremote\n", &file);
        let tx = pending(&store, &mut doc, &file);
        let target = dir.path().join(&file);
        fs::write(&target, b"first\nbase\n").unwrap();
        let next = store
            .merge_offline(&tx, vec![(file.clone(), Some(fs::read(&target).unwrap()))])
            .unwrap();
        assert!(!next.offline.is_empty());
        fs::write(&target, b"second\nfirst\nbase\n").unwrap();
        let receipt = tx.receipt.unwrap();
        fs::write(store.dir.join("receipts-v1"), &receipt.key[..12]).unwrap();
        drop(store);
        let recovered = Store::open(dir.path()).unwrap();
        let snapshot = fs::read(recovered.dir.join("doc")).unwrap();
        assert_eq!(
            fs::read_to_string(&target).unwrap(),
            "second\nfirst\nbase\nremote\n"
        );
        assert!(recovered.accepted(&receipt).unwrap());
        drop(recovered);
        let reopened = Store::open(dir.path()).unwrap();
        assert_eq!(snapshot, fs::read(reopened.dir.join("doc")).unwrap());
        assert_eq!(
            fs::metadata(reopened.dir.join("receipts-v1"))
                .unwrap()
                .len(),
            64
        );
    }

    #[test]
    fn deletion_tombstone_protects_later_recreation() {
        let (dir, store, mut doc, file) = project();
        doc.remove_file(&file);
        let tx = pending(&store, &mut doc, &file);
        let target = dir.path().join(&file);
        fs::rename(&target, store.dir.join(&tx.stage).join("0")).unwrap();
        fs::write(&target, b"new").unwrap();
        drop(store);
        let _recovered = Store::open(dir.path()).unwrap();
        assert_eq!(fs::read(target).unwrap(), b"new");
    }

    #[test]
    fn exclusive_writer_and_corrupt_pending_transaction() {
        let (dir, store, mut doc, file) = project();
        assert!(Store::open(dir.path()).is_err());
        doc.update_text("edit", &file);
        let _tx = pending(&store, &mut doc, &file);
        fs::write(store.dir.join("pending-v1"), b"truncated").unwrap();
        drop(store);
        assert!(Store::open(dir.path()).is_err());
        assert_eq!(fs::read_to_string(dir.path().join(file)).unwrap(), "base\n");
    }
}

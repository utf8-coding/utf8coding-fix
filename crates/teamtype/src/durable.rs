// SPDX-License-Identifier: AGPL-3.0-or-later
//! Single-writer redo log for the document actor. The upstream `doc` stays an
//! ordinary Automerge snapshot followed by original incremental changes.
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;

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

// While an editor owns the worktree file, its save may trail the durable
// history. These are exact versions of this file, never edit identities.
#[derive(Default, Serialize, Deserialize)]
struct EditorFile {
    before: HashSet<Hash>,
    base: Vec<Hash>,
    // The original editor-v1 fields remain readable by the earlier build.
    // Optional per-version heads follow the original map in the same record.
    #[serde(skip)]
    versions: Vec<(Hash, Vec<Hash>)>,
}

impl EditorFile {
    // A save may follow an earlier notification while newer ones are queued.
    // Discard only the versions that the editor has already saved past.
    fn advance(&mut self, digest: Hash) -> bool {
        let Some(i) = self.versions.iter().position(|(h, _)| *h == digest) else {
            return false;
        };
        self.base = self.versions.drain(..=i).next_back().unwrap().1;
        self.before.clear();
        self.before.insert(digest);
        self.before.extend(self.versions.iter().map(|(h, _)| *h));
        true
    }
}

type EditorVersions = HashMap<RelativePath, Vec<(Hash, Vec<Hash>)>>;
type Observations = HashMap<RelativePath, Hash>;

const EXIT_RECORD: &str = "editor-exit-v1";
const OBSERVER_ARG: &str = "--record-editor-exit-v1";
static CLI: OnceLock<PathBuf> = OnceLock::new();

// Linux queues directory updates and the close of a daemon-only file handle
// on the same inotify instance, even if the helper has been descheduled.
#[cfg(target_os = "linux")]
mod ordered_exit {
    use super::*;
    use rustix::fs::{
        OFlags, fcntl_setfl,
        inotify::{self, ReadFlags, WatchFlags},
    };
    use std::mem::MaybeUninit;
    use std::os::{
        fd::{AsFd, OwnedFd},
        unix::ffi::OsStrExt,
    };

    pub(super) struct Queue {
        pub events: OwnedFd,
        pub marker_watch: i32,
        _marker: File,
    }

    impl Queue {
        pub fn new(base: &Path) -> Result<Self> {
            let path = base.join(".teamtype").join(EXIT_RECORD);
            atomic_write(&path, &[])?;
            let marker = OpenOptions::new().write(true).open(&path)?;
            let events = inotify::init(inotify::CreateFlags::CLOEXEC)?;
            let marker_watch = inotify::add_watch(&events, &path, WatchFlags::CLOSE_WRITE)?;
            Ok(Self {
                events,
                marker_watch,
                _marker: marker,
            })
        }
    }

    pub fn watch(fd: impl AsFd, file: &Path) -> Result<i32> {
        let flags = WatchFlags::MODIFY
            | WatchFlags::CLOSE_WRITE
            | WatchFlags::MOVE
            | WatchFlags::CREATE
            | WatchFlags::DELETE
            | WatchFlags::ONLYDIR;
        Ok(inotify::add_watch(
            fd,
            file.parent().context("missing parent")?,
            flags,
        )?)
    }

    type Names = HashSet<(i32, Vec<u8>)>;
    pub(super) struct Writes {
        earlier: Names,
        later: Names,
        overflow: bool,
    }

    impl Writes {
        pub fn wait(marker: i32) -> Result<Self> {
            let input = std::io::stdin();
            let mut buffer = [MaybeUninit::uninit(); 8192];
            let mut reader = inotify::Reader::new(&input, &mut buffer);
            let mut writes = Self {
                earlier: Names::new(),
                later: Names::new(),
                overflow: false,
            };
            let mut exited = false;
            loop {
                let event = match reader.next() {
                    Ok(event) => event,
                    Err(rustix::io::Errno::INTR) => continue,
                    Err(rustix::io::Errno::AGAIN) if exited => return Ok(writes),
                    Err(e) => return Err(e.into()),
                };
                if event.events().contains(ReadFlags::QUEUE_OVERFLOW) {
                    return Err(anyhow::anyhow!("editor observation queue overflow"));
                }
                if event.wd() == marker {
                    ensure!(
                        event.events().contains(ReadFlags::CLOSE_WRITE),
                        "editor marker removed"
                    );
                    exited = true;
                    fcntl_setfl(&input, OFlags::NONBLOCK)?;
                } else if let Some(name) = event.file_name() {
                    let set = if exited {
                        &mut writes.later
                    } else {
                        &mut writes.earlier
                    };
                    if set.len() < 16384 {
                        set.insert((event.wd(), name.to_bytes().to_vec()));
                    } else {
                        writes.overflow = true;
                    }
                }
            }
        }

        pub fn after_exit(&self, file: &Path) -> Option<bool> {
            let key = (
                watch(std::io::stdin(), file).ok()?,
                file.file_name()?.as_bytes().to_vec(),
            );
            self.later
                .contains(&key)
                .then(|| !self.overflow && !self.earlier.contains(&key))
        }
    }
}

// The helper runs without Tokio, a document, or a network endpoint.
// Only the daemon may alter editor-v1 or the document.
#[doc(hidden)]
pub fn editor_observer_entry() -> Result<bool> {
    if std::env::args_os().nth(1).as_deref() != Some(OBSERVER_ARG.as_ref()) {
        if let Ok(exe) = std::env::current_exe() {
            let _ = CLI.set(exe);
        }
        return Ok(false);
    }
    let base = std::env::current_dir()?.canonicalize()?;
    let dir = base.join(".teamtype");
    ensure!(
        dir.canonicalize()? == dir,
        "invalid editor record directory"
    );
    let path = dir.join(EXIT_RECORD);
    ensure!(!path.is_symlink(), "invalid editor exit record");
    let mut output = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .read(true)
        .open(path)?;
    output.try_lock()?;
    output.set_len(0)?;
    #[cfg(target_os = "linux")]
    let marker = std::env::args()
        .nth(2)
        .context("missing editor marker")?
        .parse()?;
    let mut ready = std::io::stdout().lock();
    ready.write_all(&[1])?;
    ready.flush()?;
    #[cfg(target_os = "linux")]
    let writes = ordered_exit::Writes::wait(marker)?;
    #[cfg(not(target_os = "linux"))]
    if std::io::stdin().read(&mut [0])? != 0 {
        return Ok(true);
    }
    let Some(raw) = disk(&dir.join("editor-v1"))? else {
        return Ok(true);
    };
    ensure!(
        raw.len() >= 32 && hash(&raw[32..]) == raw[..32],
        "invalid editor index"
    );
    let (editors, _extra): (HashMap<RelativePath, EditorFile>, _) =
        postcard::take_from_bytes(&raw[32..])?;
    #[cfg(target_os = "linux")]
    let versions: EditorVersions = if _extra.is_empty() {
        HashMap::new()
    } else {
        postcard::from_bytes(_extra)?
    };
    let mut seen = HashMap::new();
    for (name, _entry) in editors {
        #[cfg(target_os = "linux")]
        if let Some(unchanged_before_exit) = writes.after_exit(&base.join(&name)) {
            // A late read would attribute an offline user's bytes to the editor.
            // Recover the original preimage only when there was no earlier write.
            if unchanged_before_exit {
                let mut candidates = _entry.before;
                if let Some(history) = versions.get(&name) {
                    for (digest, _) in history {
                        candidates.remove(digest);
                    }
                }
                if candidates.len() == 1 {
                    seen.insert(name, *candidates.iter().next().unwrap());
                }
            }
            continue;
        }
        if let Ok(file) = check_inside_base_dir_and_canonicalize(&base, &base.join(&name))
            && !file.starts_with(&dir)
            && file.is_file()
            && let Ok(mut input) = File::open(file)
        {
            let mut digest = Sha256::new();
            if std::io::copy(&mut input, &mut digest).is_ok() {
                seen.insert(name, Hash::from(digest.finalize()));
            }
        }
    }
    let data = postcard::to_extend(&seen, raw[..32].to_vec())?;
    output.write_all(&data)?;
    output.write_all(&hash(&data))?;
    output.sync_all()?;
    Ok(true)
}

struct Observer {
    child: Child,
    #[cfg(target_os = "linux")]
    queue: ordered_exit::Queue,
}

impl Observer {
    fn start(exe: &Path, base: &Path) -> Result<Self> {
        #[cfg(target_os = "linux")]
        let queue = ordered_exit::Queue::new(base)?;
        #[cfg(target_os = "linux")]
        let input = Stdio::from(queue.events.try_clone()?);
        #[cfg(not(target_os = "linux"))]
        let input = Stdio::piped();
        let mut command = Command::new(exe);
        command.current_dir(base).arg(OBSERVER_ARG);
        #[cfg(target_os = "linux")]
        command.arg(queue.marker_watch.to_string());
        let mut child = Self {
            child: command
                .stdin(input)
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()?,
            #[cfg(target_os = "linux")]
            queue,
        };
        let mut ready = [0];
        child.child.stdout.take().unwrap().read_exact(&mut ready)?;
        ensure!(ready == [1], "editor observer did not start");
        Ok(child)
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(crate) struct Store {
    base: PathBuf,
    dir: PathBuf,
    _lock: File,
    receipts: HashMap<Hash, Hash>,
    editors: HashMap<RelativePath, EditorFile>,
    observations: Observations,
    observer: Option<Observer>,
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
            editors: HashMap::new(),
            observations: HashMap::new(),
            observer: None,
            unsnapshotted_bytes: 0,
            unsnapshotted_commits: 0,
            snapshot_due: None,
        };
        for name in ["doc", "pending-v1", "receipts-v1", "editor-v1", EXIT_RECORD] {
            ensure!(
                !store.dir.join(name).is_symlink(),
                "symlink in Teamtype storage"
            );
        }
        if let Some(data) = disk(&store.dir.join("editor-v1"))? {
            ensure!(
                data.len() >= 32 && hash(&data[32..]) == data[..32],
                "invalid editor projection index"
            );
            let (entries, extra) = postcard::take_from_bytes(&data[32..])?;
            store.editors = entries;
            if !extra.is_empty() {
                let (versions, remaining): (EditorVersions, _) = postcard::take_from_bytes(extra)?;
                for (path, heads) in versions {
                    if let Some(entry) = store.editors.get_mut(&path) {
                        entry.versions = heads;
                    }
                }
                if !remaining.is_empty() {
                    store.observations = postcard::from_bytes(remaining)?;
                }
            }
            store.recover_observations(&data[..32])?;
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

    fn save_editors(&self) -> Result<()> {
        let path = self.dir.join("editor-v1");
        if self.editors.is_empty() {
            fs::remove_file(path)?;
            return sync_dir(&self.dir);
        }
        let mut record = postcard::to_extend(&self.editors, vec![0; 32])?;
        let versions: HashMap<_, _> = self
            .editors
            .iter()
            .filter(|(_, entry)| !entry.versions.is_empty())
            .map(|(path, entry)| (path, &entry.versions))
            .collect();
        record = postcard::to_extend(&versions, record)?;
        // Completing one file changes the index checksum. Keep the original
        // observations for the other files across a second interruption.
        if !self.observations.is_empty() {
            record = postcard::to_extend(&self.observations, record)?;
        }
        let checksum = hash(&record[32..]);
        record[..32].copy_from_slice(&checksum);
        atomic_write(&path, &record)
    }

    fn recover_observations(&mut self, index: &[u8]) -> Result<()> {
        let path = self.dir.join(EXIT_RECORD);
        if self.editors.is_empty() || !path.is_file() {
            return Ok(());
        }
        let mut file = File::open(path)?;
        // A restart can win the race with the observer's fsync. A frozen
        // observer must not keep an otherwise recoverable project offline.
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match file.try_lock_shared() {
                Ok(()) => break,
                Err(fs::TryLockError::WouldBlock) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => {
                    tracing::warn!("Editor exit record unavailable: {error}");
                    return Ok(());
                }
            }
        }
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;
        if data.len() < 64
            || &data[..32] != index
            || hash(&data[..data.len() - 32]) != data[data.len() - 32..]
        {
            return Ok(());
        }
        self.observations = postcard::from_bytes(&data[32..data.len() - 32])?;
        Ok(())
    }

    // Write the preimage before committing. A crash before the commit leaves
    // the original document and a harmless pointer to that same version.
    pub fn defer(&mut self, path: &RelativePath, before: &str, heads: &[ChangeHash]) -> Result<()> {
        if let Some(observer) = &mut self.observer
            && observer.child.try_wait()?.is_some()
        {
            self.observer = None;
        }
        if self.observer.is_none()
            && let Some(exe) = CLI.get()
        {
            match Observer::start(exe, &self.base) {
                Ok(observer) => self.observer = Some(observer),
                Err(e) => tracing::warn!("Could not observe editor saves on unexpected exit: {e}"),
            }
        }
        let target = self.target(path)?;
        #[cfg(target_os = "linux")]
        if let Some(observer) = &self.observer
            && let Err(e) = ordered_exit::watch(&observer.queue.events, &target)
        {
            tracing::warn!("Could not watch editor save order: {e}");
        }
        let current = disk(&target)?;
        let entry = self.editors.entry(path.clone()).or_default();
        if current.as_deref() == Some(before.as_bytes()) {
            *entry = EditorFile::default();
        } else if !entry.versions.is_empty()
            && let Some(data) = current
        {
            entry.advance(hash(&data));
        }
        let digest = hash(before.as_bytes());
        let version: Vec<_> = heads.iter().map(|h| h.0).collect();
        if entry.before.is_empty() {
            entry.base = version;
        } else {
            entry.versions.push((digest, version));
        }
        entry.before.insert(digest);
        self.save_editors()
    }

    pub fn editor_paths(&self) -> Vec<RelativePath> {
        self.editors.keys().cloned().collect()
    }

    pub fn observe_save(&mut self, doc: &Document, path: &RelativePath) -> Result<()> {
        if self.editors.contains_key(path) {
            let target = self.target(path)?;
            if let Ok(Some(actual)) = disk(&target) {
                if doc.current_file_content(path).map(bytes) == Some(actual.as_slice()) {
                    self.saved(path)?;
                } else if let Some(entry) = self.editors.get_mut(path)
                    && !entry.versions.is_empty()
                    && entry.advance(hash(&actual))
                {
                    self.save_editors()?;
                }
            }
        }
        Ok(())
    }

    pub fn saved(&mut self, path: &RelativePath) -> Result<()> {
        if self.editors.contains_key(path) {
            // Keep the marker until the worktree version is durable too.
            let target = self.target(path)?;
            if target.is_file() {
                OpenOptions::new()
                    .read(true)
                    .write(cfg!(windows))
                    .open(&target)?
                    .sync_all()?;
            }
            if let Some(parent) = target.parent().filter(|dir| dir.is_dir()) {
                sync_dir(parent)?;
            }
            self.editors.remove(path);
            self.observations.remove(path);
            self.save_editors()?;
        }
        Ok(())
    }

    // Called with no remaining editor writers, including immediately after
    // journal recovery. Never let the startup scan import a stale projection.
    pub fn finish_editor(&mut self, doc: &mut Document, path: &RelativePath) -> Result<()> {
        let Some(entry) = self.editors.get(path) else {
            return Ok(());
        };
        let expected = doc.current_file_content(path).map(bytes);
        let observed = self.observations.get(path);
        if observed.is_some_and(|h| expected.is_some_and(|s| hash(s) == *h)) {
            // The startup scan can import later edits directly at the latest heads.
            return self.saved(path);
        }
        let actual = disk(&self.target(path)?)?;
        let verified_base = observed.and_then(|digest| {
            let version = entry
                .versions
                .iter()
                .find(|(h, _)| h == digest)
                .map_or(&entry.base, |(_, heads)| heads);
            let heads: Vec<_> = version.iter().copied().map(ChangeHash).collect();
            doc.file_content_at(path, &heads)
                .is_ok_and(|s| hash(s.as_bytes()) == *digest)
                .then_some(heads)
        });
        // With a known exit version, a later write can be an undo or an
        // independent edit even when it exactly matches another known version.
        let offline = verified_base.is_some() && actual.as_deref().map(hash).as_ref() != observed;
        if offline || actual.as_deref() != expected {
            if let Some(data) = actual {
                if offline || !entry.before.contains(&hash(&data)) {
                    let heads = verified_base
                        .unwrap_or_else(|| entry.base.iter().copied().map(ChangeHash).collect());
                    doc.merge_editor_save(path, data, &heads)?;
                }
            } else {
                doc.remove_file(path);
            }
            self.commit(doc, HashSet::from([path.clone()]), None)?;
        }
        self.saved(path)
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
        let mut paths = paths;
        for path in paths.difference(unowned).cloned().collect::<Vec<_>>() {
            if let Ok(before) = doc.file_content_at(&path, base)
                && matches!(doc.current_file_content(&path), Some(Content::String(_)))
            {
                self.defer(&path, &before, base)?;
                paths.remove(&path);
            }
        }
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
        receipt: Option<Receipt>,
    ) -> Result<Commit> {
        let offset = fs::metadata(self.dir.join("doc"))?.len();
        let changes = doc.save_incremental();
        self.prepare(
            doc,
            HashSet::from([path]),
            changes,
            Vec::new(),
            offset,
            receipt,
        )
    }

    fn finish(
        &mut self,
        doc: &mut Document,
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
        self.complete(tx, doc)
    }

    pub fn complete(&mut self, tx: Commit, doc: &mut Document) -> Result<()> {
        if let Some(extra) = self.install(&tx, false)? {
            doc.installed_changes(&extra[tx.offline.len()..])?;
        }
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
            if (old.as_deref() == new && !self.editors.contains_key(&path))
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

    fn install(&mut self, tx: &Commit, recovery: bool) -> Result<Option<Vec<u8>>> {
        let mut replacement = None;
        loop {
            let attempt = replacement.as_ref().unwrap_or(tx);
            match self.try_install(attempt, recovery)? {
                None => return Ok(replacement.map(|tx| tx.offline)),
                Some(next) => replacement = Some(next),
            }
        }
    }

    fn try_install(&mut self, tx: &Commit, recovery: bool) -> Result<Option<Commit>> {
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
            return Ok(Some(next));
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
        // Retire the preimage before dropping the redo record. Otherwise a
        // second crash can import the worktree we just installed as another edit.
        for update in &tx.files {
            self.saved(&update.path)?;
        }
        fs::remove_file(self.dir.join("pending-v1"))?;
        sync_dir(&self.dir)?;
        fs::remove_dir_all(stage)?;
        Ok(None)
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
    fn second_crash_during_editor_recovery_keeps_other_file_observations() {
        let (dir, mut store, mut doc, first) = project();
        let second = RelativePath::new("other.txt");
        let other = dir.path().join(&second);
        fs::write(&other, "base\n").unwrap();
        doc.update_text("base\n", &second);
        store.checkpoint(&mut doc).unwrap();
        for path in [&first, &second] {
            store.defer(path, "base\n", &doc.get_heads()).unwrap();
            doc.update_text("base!\n", path);
            store.commit(&mut doc, HashSet::new(), None).unwrap();
            store.observations.insert(path.clone(), hash(b"base\n"));
        }
        store.save_editors().unwrap();
        // Crash after the first file was installed but before its journal was retired.
        let tx = pending(&store, &mut doc, &first);
        fs::rename(store.dir.join(tx.stage).join("0"), dir.path().join(&first)).unwrap();
        drop(store);
        let recovered = Store::open(dir.path()).unwrap();
        assert_eq!(recovered.editor_paths(), vec![second.clone()]);
        drop(recovered);
        // Crash again before the second file is reconciled. The user types an
        // identical insertion on the still-unmodified second file.
        fs::write(&other, "base!\n").unwrap();
        let mut resumed = Store::open(dir.path()).unwrap();
        let mut doc = resumed.load().unwrap();
        resumed.finish_editor(&mut doc, &second).unwrap();
        assert_eq!(fs::read_to_string(&other).unwrap(), "base!!\n");
        assert_eq!(
            fs::read_to_string(dir.path().join(first)).unwrap(),
            "base!\n"
        );
        assert_eq!(resumed.load().unwrap().get_heads().len(), 2);
        assert!(resumed.editor_paths().is_empty());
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
        store.complete(tx, &mut doc).unwrap();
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

// SPDX-FileCopyrightText: 2024 blinry <mail@blinry.org>
// SPDX-FileCopyrightText: 2024 zormit <nt4u@kpvn.de>
// SPDX-FileCopyrightText: 2026 Caleb Maclennan <caleb@alerque.com>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::iter::repeat_with;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use anyhow::{Context, Result};
use automerge::ChangeHash;
use automerge::{
    Patch,
    sync::{Message as AutomergeSyncMessage, State as SyncState},
};
use futures::SinkExt;
use rand::Rng;
use tokio::{
    sync::{broadcast, mpsc, oneshot},
    time::sleep,
    time::{Duration, Instant},
};
use tracing::{debug, error, info, warn};

use crate::config::{self, AppConfig};
use crate::document::{self, Document};
use crate::durable::{Receipt, Store};
use crate::editor::{self, EditorId, EditorWriter};
use crate::editor_connection::EditorConnection;
use crate::editor_protocol::{
    EditorProtocolMessageError, EditorProtocolMessageFromEditor, EditorProtocolMessageToEditor,
    IncomingMessage, JSONRPCResponse, OutgoingMessage,
};
use crate::path::{AbsolutePath, FileUri, RelativePath};
use crate::peer;
use crate::sandbox;
use crate::types::{
    ComponentMessage, CursorId, CursorState, EphemeralMessage, FileTextDelta, PatchEffect,
    TextDelta,
};
use crate::watcher::WatcherEvent;
use crate::watcher::{Watcher, WatcherEventType};
use crate::wormhole::put_secret_address_into_wormhole;

pub const TEST_FILE_PATH: &str = "text";

// These messages are sent to the task that owns the document.
#[must_use]
pub enum DocMessage {
    GetContent {
        response_tx: oneshot::Sender<Option<document::Content>>,
    },
    FromEditor(EditorId, IncomingMessage),
    ToEditor(EditorId, OutgoingMessage),
    FromWatcher(WatcherEvent),
    RescanFiles,
    Shutdown(oneshot::Sender<()>),
    RandomEdit,
    ReceiveSyncMessage {
        message: AutomergeSyncMessage,
        state: SyncState,
        response_tx: oneshot::Sender<SyncState>,
    },
    GenerateSyncMessage {
        state: SyncState,
        response_tx: oneshot::Sender<(SyncState, Option<AutomergeSyncMessage>)>,
    },
    NewEditorConnection(EditorId, EditorWriter),
    CloseEditorConnection(EditorId),
    ReceiveEphemeral(EphemeralMessage),
}

impl fmt::Debug for DocMessage {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let repr = match self {
            Self::GetContent { .. } => "GetContent".to_string(),
            Self::FromEditor(id, m) => format!("FromEditor({id}, {m:?})"),
            Self::ToEditor(id, m) => format!("ToEditor({id}, {m:?})"),
            Self::FromWatcher(e) => format!("FromWatcher({e:?}"),
            Self::RescanFiles => "RescanFiles".to_string(),
            Self::Shutdown(_) => "Shutdown".to_string(),
            Self::RandomEdit => "RandomEdit".to_string(),
            Self::ReceiveSyncMessage { .. } => "ReceiveSyncMessage".to_string(),
            Self::GenerateSyncMessage { .. } => "GenerateSyncMessage".to_string(),
            Self::NewEditorConnection(id, _) => format!("NewEditorConnection({id})"),
            Self::CloseEditorConnection(id) => format!("CloseEditorConnection({id})"),
            Self::ReceiveEphemeral(m) => format!("ReceiveEphemeral({m:?})"),
        };
        write!(f, "{repr}")
    }
}

type DocMessageSender = mpsc::Sender<DocMessage>;
type DocChangedSender = broadcast::Sender<()>;
type DocChangedReceiver = broadcast::Receiver<()>;
type EphemeralMessageSender = broadcast::Sender<EphemeralMessage>;
type EphemeralMessageReceiver = broadcast::Receiver<EphemeralMessage>;

/// This Actor is responsible for applying changes to the document asynchronously.
///
/// Any `DocMessage` that is emitted via `DocumentActorHandle` should have an effect eventually.
#[must_use]
pub struct DocumentActor {
    doc_message_rx: mpsc::Receiver<DocMessage>,
    doc_changed_ping_tx: DocChangedSender,
    ephemeral_message_tx: EphemeralMessageSender,
    editor_connections: HashMap<EditorId, (EditorConnection, EditorWriter)>,
    ephemeral_states: HashMap<CursorId, EphemeralMessage>,
    /// The Document is the main I/O managed resource of this actor.
    crdt_doc: Document,
    app_config: AppConfig,
    store: Option<Store>,
    receipt: Option<Receipt>,
    empty_save: Option<EditorProtocolMessageToEditor>,
    disconnected: Vec<EditorId>,
}

impl DocumentActor {
    fn new(
        doc_message_rx: mpsc::Receiver<DocMessage>,
        doc_changed_ping_tx: DocChangedSender,
        ephemeral_message_tx: EphemeralMessageSender,
        app_config: AppConfig,
        init: bool,
        is_host: bool,
        persist: bool,
    ) -> Self {
        // If there is a persisted version in base_dir/.teamtype/doc, load it.
        // TODO: Pull out ".teamtype" string into a constant.
        let store =
            persist.then(|| Store::open(&app_config.base_dir).expect("recover Teamtype history"));
        let persistence_file = app_config.base_dir.join(".teamtype/doc");
        let persistence_file_exists = sandbox::exists(&app_config.base_dir, &persistence_file)
            .expect("Could not check for the existence of the persistence file");

        let load_crdt_doc = persistence_file_exists && !init && persist;
        let crdt_doc = if load_crdt_doc {
            debug!(
                "Loading persisted CRDT document from '{}'.",
                persistence_file.display()
            );
            store
                .as_ref()
                .unwrap()
                .load()
                .expect("load persisted Teamtype history")
        } else {
            Document::default()
        };
        debug!("Loading CRDT document completed.");

        let mut s = Self {
            doc_message_rx,
            doc_changed_ping_tx,
            ephemeral_message_tx,
            editor_connections: HashMap::default(),
            ephemeral_states: HashMap::default(),
            app_config,
            crdt_doc,
            store,
            receipt: None,
            empty_save: None,
            disconnected: Vec::new(),
        };

        if load_crdt_doc {
            s.finish_editors();
        }
        if persistence_file_exists && persist {
            s.read_current_content_from_dir(init);
        } else if is_host {
            s.read_current_content_from_dir(true);
        }

        if let Some(store) = &mut s.store {
            store
                .checkpoint(&mut s.crdt_doc)
                .expect("checkpoint Teamtype history");
        }
        s
    }

    // Only the actor can make a change visible. Complete the durable commit
    // before another message can request sync, or an editor sees a response.
    fn publish(&mut self, paths: HashSet<RelativePath>) {
        if let Some(store) = &mut self.store {
            store
                .commit(&mut self.crdt_doc, paths, self.receipt.take())
                .expect("commit Teamtype history");
        } else {
            for path in paths {
                match self.current_file_content(&path) {
                    Some(document::Content::String(s)) => {
                        self.ensure_file_has_bytes(&path, s.as_bytes())
                    }
                    Some(document::Content::Bytes(b)) => self.ensure_file_has_bytes(&path, b),
                    None => {
                        if let Err(e) = sandbox::remove_file(
                            &self.app_config.base_dir,
                            &self.absolute_path_for_file_path(&path),
                        ) {
                            warn!("Failed to remove file {path}: {e}");
                        }
                    }
                }
            }
        }
        let _ = self.doc_changed_ping_tx.send(());
    }

    fn finish_editors(&mut self) {
        if let Some(store) = &mut self.store {
            for path in store.editor_paths() {
                store
                    .finish_editor(&mut self.crdt_doc, &path)
                    .expect("recover editor save");
            }
        }
    }

    fn release_file(&mut self, path: &RelativePath) {
        if !self.owns(path) {
            return;
        }
        if let Some(store) = &mut self.store {
            store
                .finish_editor(&mut self.crdt_doc, path)
                .expect("finish editor save");
        }
        let absolute = self.absolute_path_for_file_path(path);
        if absolute.is_file() {
            self.file_created_or_changed(path);
        } else if absolute.try_exists().is_ok_and(|exists| !exists) {
            self.file_removed(path);
        }
        self.publish(HashSet::new());
    }

    fn disconnect(&mut self, id: EditorId) {
        if let Some((connection, _)) = self.editor_connections.remove(&id) {
            for path in connection.open_files() {
                self.release_file(path);
            }
        }
    }

    /// If any editor owns the file, it means that the daemon doesn't have ownership.
    #[must_use]
    fn owns(&self, file_path: &RelativePath) -> bool {
        !self
            .editor_connections
            .values()
            .any(|connection| connection.0.owns(file_path))
    }

    async fn handle_message(&mut self, message: DocMessage) {
        debug!("Handling doc message: {message:?}");
        match message {
            DocMessage::GetContent { response_tx } => {
                response_tx
                    .send(
                        self.current_file_content(&RelativePath::new(TEST_FILE_PATH))
                            .cloned(),
                    )
                    .expect("Failed to send content to response channel");
            }
            DocMessage::RandomEdit => {
                let delta = self.random_delta();
                let message = ComponentMessage::Edit {
                    file_path: RelativePath::new(TEST_FILE_PATH),
                    delta,
                };
                self.process_component_message(None, &message).await;
            }
            DocMessage::FromEditor(editor_id, message) => {
                self.handle_message_from_editor(editor_id, message).await;
            }
            DocMessage::ToEditor(editor_id, message) => {
                self.send_to_editor_client(&editor_id, message).await;
            }
            DocMessage::FromWatcher(watcher_event) => {
                self.handle_watcher_event(&watcher_event);
                self.publish(HashSet::new());
            }
            DocMessage::RescanFiles => {
                self.read_current_content_from_dir(false);
                self.publish(HashSet::new());
            }
            DocMessage::Shutdown(done) => {
                self.finish_editors();
                self.publish(HashSet::new());
                if let Some(store) = &mut self.store {
                    store.checkpoint_if_dirty(&mut self.crdt_doc);
                }
                let _ = done.send(());
            }
            DocMessage::ReceiveSyncMessage {
                message,
                state: mut peer_state,
                response_tx,
            } => {
                let heads_before_sync_message = self.get_heads();

                let patches = self.apply_sync_message_to_doc(message, &mut peer_state);

                let patch_effects = PatchEffect::from_crdt_patches(&patches);

                let mut file_deltas = vec![];
                let mut paths = HashSet::new();

                for patch_effect in patch_effects {
                    match patch_effect {
                        PatchEffect::FileChange(file_text_delta) => {
                            paths.insert(file_text_delta.file_path.clone());
                            file_deltas.push(file_text_delta);
                        }
                        PatchEffect::FileRemoval(file_path) => {
                            paths.insert(file_path.clone());
                            if !self.owns(&file_path) {
                                // At least one editor has the file open. We want to allow it to
                                // keep editing it. Conceptually, we want to treat the file as
                                // still there, but send deltas to the editor to make it empty.

                                // Delete all previous file_deltas touching that file. After the
                                // deletion, they are now irrelevant to the editor. And it's easier
                                // for us to find out the file's content directly before the sync
                                // message was applied.
                                file_deltas.retain(|d| d.file_path != file_path);

                                let content_before_sync_message = self
                                    .file_content_at(&file_path, &heads_before_sync_message)
                                    .expect("Could not get file content at heads");

                                // Create a delta that deletes all the previous content.
                                let mut text_delta = TextDelta::default();
                                text_delta.delete(content_before_sync_message.chars().count());
                                let delta = FileTextDelta {
                                    file_path: file_path.clone(),
                                    delta: text_delta,
                                };
                                file_deltas.push(delta);

                                // If the file doesn't exist anymore after the sync message was
                                // applied (which is now!), we'd like it to be there again. So
                                // re-create an empty version.
                                if self.crdt_doc.file_exists(&file_path) {
                                    // If the file is still there, the upcoming patches of the sync
                                    // message will re-add it for us. In that case, we don't want
                                    // to touch it in the doc, because we will send the
                                    // modifications to the editors, and these contents should be
                                    // consistent. So we don't need to do anything.
                                } else {
                                    info!(
                                        "Peer deleted {file_path}, but you have it open in an editor. Bringing back an empty version."
                                    );
                                    self.crdt_doc.update_text("", &file_path);
                                }
                            }
                        }
                        PatchEffect::FileBytes(file_path, _) => {
                            paths.insert(file_path);
                        }
                        PatchEffect::NoEffect => {}
                    }
                }

                let unowned = paths.iter().filter(|p| self.owns(p)).cloned().collect();
                if let Some(store) = &mut self.store {
                    store
                        .receive(
                            &mut self.crdt_doc,
                            paths,
                            &heads_before_sync_message,
                            &unowned,
                        )
                        .expect("commit received Teamtype history");
                    let _ = self.doc_changed_ping_tx.send(());
                } else {
                    self.publish(paths);
                }

                for file_text_delta in &file_deltas {
                    let message = ComponentMessage::Edit {
                        file_path: file_text_delta.file_path.clone(),
                        delta: file_text_delta.delta.clone(),
                    };
                    self.broadcast_to_editors(None, &message).await;
                }

                if response_tx.send(peer_state).is_err() {
                    warn!("Failed to send peer state in response to ReceiveSyncMessage.");
                }
            }
            DocMessage::GenerateSyncMessage {
                state: mut peer_state,
                response_tx,
            } => {
                let message = self.crdt_doc.generate_sync_message(&mut peer_state);

                if response_tx.send((peer_state, message)).is_err() {
                    warn!(
                        "Failed to send peer state and sync message in response to GenerateSyncMessage."
                    );
                }
            }
            DocMessage::NewEditorConnection(id, editor_writer) => {
                let editor_connection_id = self.cursor_id(id);
                self.editor_connections.insert(
                    id,
                    (
                        EditorConnection::new(editor_connection_id, self.app_config.clone()),
                        editor_writer,
                    ),
                );

                // Send all known cursor states to editor.
                for (cursor_id, ephemeral_message) in self.ephemeral_states.clone() {
                    let message = ComponentMessage::Cursor {
                        cursor_id: cursor_id.clone(),
                        cursor_state: ephemeral_message.cursor_state.clone(),
                    };
                    self.send_to_editor(id, &message).await;
                }
            }
            DocMessage::CloseEditorConnection(editor_id) => {
                self.disconnect(editor_id);

                let cursor_id = self.cursor_id(editor_id);
                debug!("Deleting cursor {cursor_id}.");
                self.maybe_delete_cursor_position(&cursor_id).await;
            }
            DocMessage::ReceiveEphemeral(ephemeral_message) => {
                self.react_to_ephemeral_message(ephemeral_message).await;
            }
        }
    }

    fn absolute_path_for_file_path(&self, file_path: &RelativePath) -> AbsolutePath {
        AbsolutePath::from_parts(&self.app_config.base_dir, file_path)
            .expect("base_dir should be absolute")
    }

    // Returns the messages to send back to the editor which made the request.
    async fn react_to_message_from_editor(
        &mut self,
        editor_id: EditorId,
        message: &EditorProtocolMessageFromEditor,
    ) -> Result<Vec<EditorProtocolMessageToEditor>, EditorProtocolMessageError> {
        // First, convert the editor message into a component message (+ transformed edits from the
        // OT server).
        let mut first_open = false;
        if let EditorProtocolMessageFromEditor::Open { uri, .. } = message
            && let Ok(uri) = FileUri::try_from(uri.clone())
        {
            let absolute = uri.to_absolute_path();
            if let Ok(path) = RelativePath::try_from_absolute(&self.app_config.base_dir, &absolute)
            {
                first_open = self.owns(&path) && absolute.is_file();
            }
        }
        let (inside_message, mut messages_to_editor) = self
            .editor_connections
            .get_mut(&editor_id)
            .expect("Could not get editor connection")
            .0
            .message_from_editor(message)?;

        if first_open && let ComponentMessage::Open { file_path, .. } = &inside_message {
            // A save just before open may still be queued in the watcher.
            self.file_created_or_changed(file_path);
            self.publish(HashSet::new());
        }

        // Then, forward them to the "core", and get back component messages that should be
        // returned to the editor (because, for example, it opened a file with a not up-to-date
        // content.)
        let component_messages_to_editor = self
            .process_component_message(Some(editor_id), &inside_message)
            .await;

        // And finally, send these component messages back to the editor connection (pass them
        // through the OT server), to retrieve raw messages for the editor.
        let mut more_messages_to_editor =
            self.process_in_editor(editor_id, component_messages_to_editor);

        messages_to_editor.append(&mut more_messages_to_editor);

        Ok(messages_to_editor)
    }

    #[must_use]
    fn cursor_id(&self, editor_id: EditorId) -> String {
        self.crdt_doc.actor_id() + "-" + editor_id.to_string().as_str()
    }

    // Look up the durable operation before touching connection-local OT counters.
    // Plain JSON-RPC request numbers are routinely reused after reconnects.
    async fn editor_request(
        &mut self,
        editor_id: EditorId,
        payload: &EditorProtocolMessageFromEditor,
    ) -> Result<(String, Vec<EditorProtocolMessageToEditor>), EditorProtocolMessageError> {
        use EditorProtocolMessageFromEditor::{Edit, ReplaceOnce};
        let invalid = |s: &str| EditorProtocolMessageError {
            code: -32602,
            message: s.to_owned(),
            data: None,
        };
        let key = match payload {
            Edit {
                operation_id: Some(_),
                base_hash: None,
                ..
            } if self.store.is_some() => return Err(invalid("Keyed edits require baseHash")),
            Edit {
                operation_id: Some(key),
                ..
            } if self.store.is_some() => Some(key),
            ReplaceOnce {
                operation_id: key, ..
            } => Some(key),
            _ => None,
        };
        let receipt = if let Some(key) = key {
            if key.is_empty() || key.len() > 128 {
                return Err(invalid("Invalid operation ID"));
            }
            let store = self
                .store
                .as_ref()
                .ok_or_else(|| invalid("Persistence disabled"))?;
            let receipt = Receipt::new(
                key,
                &serde_json::to_vec(payload).expect("serialize request"),
            );
            if store
                .accepted(&receipt)
                .map_err(|e| invalid(&e.to_string()))?
            {
                return Ok(("already_applied".into(), Vec::new()));
            }
            Some(receipt)
        } else {
            None
        };
        if let ReplaceOnce {
            uri,
            old_text,
            new_text,
            ..
        } = payload
        {
            let absolute = FileUri::try_from(uri.clone())
                .map_err(|_| invalid("Invalid URI"))?
                .to_absolute_path();
            let path = RelativePath::try_from_absolute(&self.app_config.base_dir, &absolute)
                .map_err(|_| invalid("Invalid path"))?;
            // A keyed command does not acquire editor ownership. In particular,
            // replaying a committed request must not cause an open/close write.
            if !absolute.is_file() || sandbox::ignored(&self.app_config, &absolute).unwrap_or(true)
            {
                return Err(invalid("File missing or ignored"));
            }
            if self.owns(&path) {
                // A local save may still be waiting in the watcher's debounce queue.
                let data = sandbox::read_file(&self.app_config.base_dir, &absolute)
                    .map_err(|_| invalid("Cannot read file"))?;
                let text = String::from_utf8(data).map_err(|_| invalid("unsupported_text"))?;
                self.crdt_doc.update_text(&text, &path);
                self.publish(HashSet::new());
            }
            let Some(document::Content::String(text)) = self.current_file_content(&path) else {
                return Err(invalid("Invalid text file"));
            };
            if old_text.is_empty() {
                return Err(invalid("invalid_text"));
            }
            let start = text
                .find(old_text)
                .ok_or_else(|| invalid("text_not_found"))?;
            let first = text[start..].chars().next().unwrap().len_utf8();
            if text[start + first..].contains(old_text) {
                return Err(invalid("ambiguous_match"));
            }
            if text.len() - old_text.len() + new_text.len() > 2 * 1024 * 1024 {
                return Err(invalid("unsupported_text"));
            }
            if old_text == new_text {
                self.receipt = receipt;
                self.publish(HashSet::new());
                return Ok(("unchanged".into(), Vec::new()));
            }
            // Keep the original character IDs around the changed range. Replacing
            // the entire anchor moves concurrent edits at its start or end.
            let prefix = old_text
                .chars()
                .zip(new_text.chars())
                .take_while(|(a, b)| a == b)
                .map(|(c, _)| c.len_utf8())
                .sum::<usize>();
            let suffix = old_text[prefix..]
                .chars()
                .rev()
                .zip(new_text[prefix..].chars().rev())
                .take_while(|(a, b)| a == b)
                .map(|(c, _)| c.len_utf8())
                .sum::<usize>();
            let mut delta = TextDelta::default();
            delta.retain(text[..start + prefix].chars().count());
            delta.delete(old_text[prefix..old_text.len() - suffix].chars().count());
            delta.insert(&new_text[prefix..new_text.len() - suffix]);
            self.receipt = receipt;
            // This is a command against the actor's current document. Notify the
            // requester too so its open buffer gets the normal OT update.
            self.process_component_message(
                None,
                &ComponentMessage::Edit {
                    file_path: path,
                    delta,
                },
            )
            .await;
            return Ok(("success".into(), Vec::new()));
        }
        self.receipt = receipt;
        if let Edit {
            uri,
            operation_id: Some(operation_id),
            save_empty: true,
            ..
        } = payload
            && self.receipt.is_some()
        {
            self.empty_save = Some(EditorProtocolMessageToEditor::SaveEmpty {
                uri: uri.clone(),
                operation_id: operation_id.clone(),
            });
        }
        let result = self.react_to_message_from_editor(editor_id, payload).await;
        self.receipt = None;
        self.empty_save = None;
        result.map(|messages| ("success".into(), messages))
    }

    async fn handle_message_from_editor(&mut self, editor_id: EditorId, message: IncomingMessage) {
        match message {
            IncomingMessage::Request { id, payload } => {
                let result = self.editor_request(editor_id, &payload).await;
                match result {
                    Err(error) => {
                        error!("Error for JSON-RPC request: {:?}", error);
                        self.send_to_editor_client(
                            &editor_id,
                            OutgoingMessage::Response(JSONRPCResponse::RequestError {
                                id: Some(id),
                                error,
                            }),
                        )
                        .await;
                    }
                    Ok((result, messages)) => {
                        self.send_to_editor_client(
                            &editor_id,
                            OutgoingMessage::Response(JSONRPCResponse::RequestSuccess {
                                id,
                                result,
                            }),
                        )
                        .await;
                        for message in messages {
                            self.send_to_editor_client(
                                &editor_id,
                                OutgoingMessage::Notification(message),
                            )
                            .await;
                        }
                    }
                }
            }
            IncomingMessage::Notification { payload } => {
                let _ = self.editor_request(editor_id, &payload).await;
            }
        }
    }

    fn handle_watcher_event(&mut self, watcher_event: &WatcherEvent) {
        if watcher_event.event_type == WatcherEventType::Rescan {
            return;
        }
        let Ok(relative_file_path) =
            RelativePath::try_from_path(&self.app_config.base_dir, &watcher_event.file_path)
        else {
            return;
        };

        if !self.owns(&relative_file_path) {
            if let Some(store) = &mut self.store {
                store
                    .observe_save(&self.crdt_doc, &relative_file_path)
                    .expect("observe editor save");
            }
        } else {
            match watcher_event.event_type {
                WatcherEventType::Rescan => {} // The debounced scan follows every event.
                WatcherEventType::Created | WatcherEventType::Changed => {
                    self.file_created_or_changed(&relative_file_path);
                }
                WatcherEventType::Removed => {
                    if !watcher_event.file_path.exists() {
                        self.file_removed(&relative_file_path);
                    }
                }
            }
        }
    }

    fn file_removed(&mut self, relative_file_path: &RelativePath) {
        self.remove_file(relative_file_path);
    }

    // We react to file creations and changes in the same way because macOS sometimes
    // registers a creation when the file is only changed. We check whether or not the CRDT
    // contains the file already in the `update_text` method anyway.
    fn file_created_or_changed(&mut self, relative_file_path: &RelativePath) {
        let file_path = self.absolute_path_for_file_path(relative_file_path);
        let new_content = match sandbox::read_file(&self.app_config.base_dir, &file_path) {
            Ok(content) => content,
            Err(e) => {
                warn!(
                    "The file watcher noticed a file creation/change for {relative_file_path}, \
                    but we couldn't read it: {e} (probably it was deleted after the change?)"
                );
                return;
            }
        };
        self.crdt_doc
            .import_disk(relative_file_path, Some(new_content));
    }

    #[must_use]
    fn apply_sync_message_to_doc(
        &mut self,
        message: AutomergeSyncMessage,
        peer_state: &mut SyncState,
    ) -> Vec<Patch> {
        self.crdt_doc
            .receive_sync_message_log_patches(message, peer_state)
    }

    #[must_use]
    fn get_heads(&mut self) -> Vec<ChangeHash> {
        self.crdt_doc.get_heads()
    }

    #[must_use]
    fn random_delta(&self) -> TextDelta {
        let Some(document::Content::String(text)) =
            self.current_file_content(&RelativePath::new(TEST_FILE_PATH))
        else {
            panic!("Should have initialized text before performing random edit");
        };
        let mut rng = rand::thread_rng();
        let options = ["d", "ü", "🥕", "💚", "\n"];
        let random_text: String = repeat_with(|| options[rng.gen_range(0..options.len())])
            .take(4)
            .collect();
        let text_length = text.chars().count();
        let random_position = rng.gen_range(0..=text_length);

        let mut delta = TextDelta::default();
        delta.retain(random_position);
        delta.insert(&random_text);

        // TODO: Delete the end/beginning of the content on purpose sometimes!
        // Goal is to make "more critical" edits more likely. Like an "inverted" gauss curve :D
        let mut deletion_length = 0;
        if (text_length - random_position) > 0 {
            deletion_length = rng.gen_range(0..(text_length - random_position));
            deletion_length = deletion_length.min(3);
        }
        delta.delete(deletion_length);

        delta
    }

    async fn send_to_editor_client(&mut self, editor_id: &EditorId, message: OutgoingMessage) {
        let Some(connection) = self.editor_connections.get_mut(editor_id) else {
            return;
        };

        connection.1.send(message).await.unwrap_or_else(|err| {
            error!("Failed to send message to editor: {err} Removing editor.");
            // A send can fail while an empty-file transaction is pending. Do
            // not start another transaction from inside that transaction.
            self.disconnected.push(*editor_id);
        });
    }

    fn ensure_file_has_bytes(&self, file_path: &RelativePath, bytes: &[u8]) {
        let abs_path = self.absolute_path_for_file_path(file_path);
        if sandbox::exists(&self.app_config.base_dir, &abs_path)
            .expect("Failed to check for file existence before writing to it")
        {
            // Special case: If we want to write a .git/objects/... file, and there's one already
            // there, assume that it's content will be okay. We do this because Git marks object
            // files as read-only, and we'd need to force-overwrite it. But because the objects are
            // content-addressable, its content should be fine anyway.
            if file_path.starts_with(".git/objects") {
                debug!("Not trying to replace existing file in .git/objects.");
                return;
            }

            if let Ok(current_bytes) = sandbox::read_file(&self.app_config.base_dir, &abs_path) {
                if bytes == current_bytes {
                    debug!("File content is already the desired one, not writing.");
                    return;
                }
            } else {
                debug!("Failed to read {abs_path} to check for equal content before writing.");
            }
        } else {
            info!("Creating file {file_path}.");
        }

        sandbox::write_file(&self.app_config.base_dir, &abs_path, bytes)
            .unwrap_or_else(|err| panic!("Failed to write to file {abs_path}: {err}"));
    }

    fn read_current_content_from_dir(&mut self, init: bool) {
        debug!("Reading current contents from disk (init: {init}).");
        for file_path in sandbox::enumerate_non_ignored_files(&self.app_config) {
            match sandbox::read_file(&self.app_config.base_dir, &file_path) {
                Ok(bytes) => {
                    let relative_file_path =
                        RelativePath::try_from_path(&self.app_config.base_dir, &file_path)
                            .expect("Walked file path should be within base directory");
                    if self.owns(&relative_file_path) {
                        if init {
                            let content = match String::from_utf8(bytes) {
                                Ok(text) => document::Content::String(text),
                                Err(err) => document::Content::Bytes(err.into_bytes()),
                            };
                            self.crdt_doc.set_file(content, &relative_file_path);
                        } else {
                            self.crdt_doc.import_disk(&relative_file_path, Some(bytes));
                        }
                    } else if let Some(store) = &mut self.store
                        && matches!(self.crdt_doc.current_file_content(&relative_file_path), Some(document::Content::String(s)) if s.as_bytes() == bytes)
                    {
                        store
                            .saved(&relative_file_path)
                            .expect("confirm editor save");
                    }
                }
                Err(e) => {
                    warn!("Failed to read file '{}': {e}", file_path.display());
                }
            }
        }

        for relative_file_path in self.crdt_doc.files() {
            let absolute_file_path = self.absolute_path_for_file_path(&relative_file_path);
            if !sandbox::exists(&self.app_config.base_dir, &absolute_file_path)
                .expect(
                    "Should have been able to check for file existence while reading current directory content"
                )
                && self.owns(&relative_file_path)
            {
                warn!(
                        "File {relative_file_path} exists in the CRDT, but not on disk. Deleting from CRDT."
                    );
                self.remove_file(&relative_file_path);
            }
        }
    }

    fn current_file_content(&self, file_path: &RelativePath) -> Option<&document::Content> {
        self.crdt_doc.current_file_content(file_path)
    }

    fn file_content_at(&self, file_path: &RelativePath, heads: &[ChangeHash]) -> Result<String> {
        self.crdt_doc.file_content_at(file_path, heads)
    }

    fn remove_file(&mut self, file_path: &RelativePath) {
        if self.owns(file_path) {
            self.crdt_doc.remove_file(file_path);
        } else {
            // TODO: Once we remove the concept of ownership entirely, make sure to send proper
            // ComponentMessage to the editors that remove their entire content.
        }
    }

    /// Called when a component message is sent "into the core".
    /// Returns the component messages to send back to the editor that sent the component message.
    /// `from_editor` must be `None` if the component message originates from the "CRDT component".
    async fn process_component_message(
        &mut self,
        from_editor: Option<EditorId>,
        message: &ComponentMessage,
    ) -> Vec<ComponentMessage> {
        let mut to_editor = vec![];

        match message {
            ComponentMessage::Open { file_path, content } => {
                if let Some(document::Content::String(crdt_content)) =
                    self.current_file_content(file_path)
                {
                    // We want to compare the content sent along with the "open" with the content
                    // that's known to the CRDT.
                    let chunks = dissimilar::diff(content, crdt_content);
                    if let [] | [dissimilar::Chunk::Equal(_)] = chunks.as_slice() {
                        // The contents match, nothing to do.
                    } else {
                        // The editor's content and the CRDT content differ. Update the editor to
                        // match.
                        let text_delta: TextDelta = chunks.into();
                        let update_message = ComponentMessage::Edit {
                            file_path: file_path.clone(),
                            delta: text_delta,
                        };

                        to_editor.push(update_message);
                    }
                } else {
                    // The file doesn't exist yet - create it in the Automerge document.
                    self.crdt_doc
                        .set_file(document::Content::String(content.clone()), file_path);
                    self.publish(HashSet::from([file_path.clone()]));
                }
            }
            ComponentMessage::Close { file_path } => {
                self.release_file(file_path);
            }
            ComponentMessage::Edit { file_path, delta } => {
                // The original editor protocol leaves saving to the editor. Keyed
                // RPC tools without the editor save handshake expect synchronous writes.
                let editor_saves = self.store.is_some()
                    && !self.owns(file_path)
                    && (from_editor.is_none()
                        || self.receipt.is_none()
                        || self.empty_save.is_some());
                if editor_saves {
                    let heads = self.get_heads();
                    if let Some(document::Content::String(before)) =
                        self.crdt_doc.current_file_content(file_path)
                    {
                        self.store
                            .as_mut()
                            .unwrap()
                            .defer(file_path, before, &heads)
                            .expect("record editor save");
                    }
                }
                self.crdt_doc.apply_delta_to_doc(delta, file_path).expect("Failed to apply delta to document while handling edit ComponentMessage. Probably the delta doesn't fit the document content.");
                if let Some(id) = from_editor
                    && editor_saves
                    && !delta.0.is_empty()
                    && matches!(self.current_file_content(file_path),Some(document::Content::String(text)) if text.is_empty())
                {
                    // VS Code rejects a save when the daemon has already replaced
                    // the file with an empty one. Let the originating editor save
                    // after journal sync, then finish the projection if necessary.
                    let path = self.absolute_path_for_file_path(file_path);
                    let tx = self
                        .store
                        .as_ref()
                        .unwrap()
                        .stage_empty(&mut self.crdt_doc, file_path.clone(), self.receipt.take())
                        .expect("journal empty file");
                    if let Some(notification) = self.empty_save.take() {
                        self.send_to_editor_client(
                            &id,
                            OutgoingMessage::Notification(notification),
                        )
                        .await;
                    } else {
                        // 0.8.2 saves incoming edits but skips a locally cleared
                        // buffer. An empty OT operation lets it save without
                        // changing the text or losing revision accounting.
                        self.send_to_editor(
                            id,
                            &ComponentMessage::Edit {
                                file_path: file_path.clone(),
                                delta: TextDelta(vec![crate::types::TextOp::Insert(String::new())]),
                            },
                        )
                        .await;
                    }
                    let deadline = Instant::now() + Duration::from_millis(200);
                    while path.metadata().is_ok_and(|m| m.len() != 0) && Instant::now() < deadline {
                        sleep(Duration::from_millis(5)).await;
                    }
                    self.store
                        .as_mut()
                        .unwrap()
                        .complete(tx, &mut self.crdt_doc)
                        .expect("complete empty file");
                    self.store
                        .as_mut()
                        .unwrap()
                        .saved(file_path)
                        .expect("confirm empty save");
                    let _ = self.doc_changed_ping_tx.send(());
                } else if editor_saves {
                    self.publish(HashSet::new());
                } else {
                    self.publish(HashSet::from([file_path.clone()]));
                    if let Some(store) = &mut self.store {
                        store.saved(file_path).expect("confirm direct save");
                    }
                }
            }
            ComponentMessage::Cursor {
                cursor_id,
                cursor_state,
            } => {
                if let Some(store) = &mut self.store {
                    store
                        .observe_save(&self.crdt_doc, &cursor_state.file_path)
                        .expect("record editor save");
                }
                let next_sequence_number =
                    if let Some(old_cursor_state) = self.ephemeral_states.get_mut(cursor_id) {
                        old_cursor_state.sequence_number + 1
                    } else {
                        0
                    };

                let new_cursor_state = EphemeralMessage {
                    cursor_id: cursor_id.clone(),
                    sequence_number: next_sequence_number,
                    cursor_state: cursor_state.clone(),
                };

                self.ephemeral_states
                    .insert(cursor_id.clone(), new_cursor_state.clone());

                let _ = self.ephemeral_message_tx.send(new_cursor_state);
            }
        }

        self.broadcast_to_editors(from_editor, message).await;

        if let ComponentMessage::Edit { file_path, .. } = message
            && let Some(document::Content::String(text)) = self.current_file_content(file_path)
        {
            // A concurrent save may have contributed operations in addition
            // to the one sent by the editor. Deliver those in OT order too.
            let corrections: Vec<_> = self
                .editor_connections
                .iter()
                .filter_map(|(&id, (editor, _))| {
                    editor
                        .correction(file_path, text)
                        .map(|update| (id, update))
                })
                .collect();
            for (id, update) in corrections {
                if Some(id) == from_editor {
                    to_editor.push(update);
                } else {
                    self.send_to_editor(id, &update).await;
                }
            }
        }

        to_editor
    }

    // Send component message to all editors, excluding `exclude_id`.
    async fn broadcast_to_editors(
        &mut self,
        exclude_id: Option<EditorId>,
        message: &ComponentMessage,
    ) {
        let editor_ids: Vec<EditorId> = self.editor_connections.keys().copied().collect();
        for editor_id in editor_ids {
            if Some(editor_id) == exclude_id {
                continue;
            }

            self.send_to_editor(editor_id, message).await;
        }
    }

    // Returns the protocol messages that should be sent to the editor.
    #[must_use]
    fn process_in_editor(
        &mut self,
        editor_id: EditorId,
        messages: Vec<ComponentMessage>,
    ) -> Vec<EditorProtocolMessageToEditor> {
        let mut all_responses = vec![];
        let Some((connection, _)) = self.editor_connections.get_mut(&editor_id) else {
            return all_responses;
        };

        for message in messages {
            let mut responses = connection.message_from_inside(&message);
            all_responses.append(&mut responses);
        }

        all_responses
    }

    async fn send_to_editor(&mut self, editor_id: EditorId, message: &ComponentMessage) {
        let messages_to_editor = self.process_in_editor(editor_id, vec![message.clone()]);

        for message_to_editor in messages_to_editor {
            self.send_to_editor_client(
                &editor_id,
                OutgoingMessage::Notification(message_to_editor),
            )
            .await;
        }
    }

    async fn react_to_ephemeral_message(&mut self, new_ephemeral_message: EphemeralMessage) {
        let cursor_id = new_ephemeral_message.cursor_id.clone();
        let cursor_state = new_ephemeral_message.cursor_state.clone();

        if let Some(existing_state) = self.ephemeral_states.get_mut(&cursor_id)
            && new_ephemeral_message.sequence_number <= existing_state.sequence_number
        {
            // We've already seen a newer ephemeral message for this cursor_id, thus ignoring
            // this older one.
            return;
        }
        self.ephemeral_states
            .insert(cursor_id.clone(), new_ephemeral_message.clone());

        // Broadcast to peers.
        let _ = self.ephemeral_message_tx.send(new_ephemeral_message);

        // Broadcast to editors.
        self.broadcast_to_editors(
            None,
            &ComponentMessage::Cursor {
                cursor_id,
                cursor_state,
            },
        )
        .await;
    }

    async fn maybe_delete_cursor_position(&mut self, cursor_id: &CursorId) {
        let message = ComponentMessage::Cursor {
            cursor_id: cursor_id.clone(),
            cursor_state: CursorState {
                name: None,
                // NOTE: The "cursor" message doesn't have a specific
                // deletion mechanism. We get around this by setting it to an empty file path,
                // which means it will disappear from any previous file path.
                file_path: RelativePath::new(""),
                ranges: vec![],
            },
        };

        self.process_component_message(None, &message).await;

        self.ephemeral_states.remove(cursor_id);
    }

    async fn run(&mut self) {
        loop {
            // Only compact between actor messages, after the journal has been
            // cleared. No timer is needed for an idle, clean project.
            let next = if let Some(store) = &mut self.store
                && let Some(deadline) = store.deadline()
            {
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(deadline) => {
                        store.checkpoint_if_dirty(&mut self.crdt_doc);
                        continue;
                    }
                    message = self.doc_message_rx.recv()=>message,
                }
            } else {
                self.doc_message_rx.recv().await
            };
            let Some(message) = next else {
                break;
            };
            let stopping = matches!(message, DocMessage::Shutdown(_));
            self.handle_message(message).await;
            for id in std::mem::take(&mut self.disconnected) {
                self.disconnect(id);
            }
            if stopping {
                break;
            }
        }
        debug!("Channel towards document handle has been closed (probably shutting down).");
    }
}

/// This handle knows how to talk to the `DocumentActor` and provides an interface for doing so.
///
/// The main interfaces for doing so is through sending `DocMessage`s with `send_message`.
/// An alternative pathway is to subscribe to documents changes through `subscribe_document_changes`.
///
/// The rest of the methods are used for instrumentation (e.g. by the fuzzer).
#[derive(Clone)]
#[must_use]
pub struct DocumentActorHandle {
    doc_message_tx: DocMessageSender,
    doc_changed_ping_tx: DocChangedSender,
    ephemeral_message_tx: EphemeralMessageSender,
    next_id: Arc<AtomicUsize>,
}

impl DocumentActorHandle {
    pub fn new(app_config: &AppConfig, init: bool, is_host: bool, persist: bool) -> Self {
        // The document task will receive messages on this channel.
        let (doc_message_tx, doc_message_rx) = mpsc::channel(1);

        // The document task will send a ping on this channel whenever it changes.
        // The sync tasks will subscribe to it, and react to it by syncing with the peers.
        let (doc_changed_ping_tx, _doc_changed_ping_rx) = broadcast::channel::<()>(1);

        // The document actor will send ephemeral messages for other peers to this channel.
        let (ephemeral_message_tx, _ephemeral_message_rx) =
            broadcast::channel::<EphemeralMessage>(100);

        let mut actor = DocumentActor::new(
            doc_message_rx,
            doc_changed_ping_tx.clone(),
            ephemeral_message_tx.clone(),
            app_config.clone(),
            init,
            is_host,
            persist,
        );

        tokio::spawn(async move { actor.run().await });

        Self {
            doc_message_tx,
            doc_changed_ping_tx,
            ephemeral_message_tx,
            next_id: Arc::default(),
        }
    }

    /// The TCP and socket connections will send messages through this when they receive something.
    pub async fn send_message(&self, message: DocMessage) {
        let _ = self.doc_message_tx.send(message).await;
    }

    pub async fn shutdown(&self) -> Result<()> {
        let (reply, done) = oneshot::channel();
        self.send_message(DocMessage::Shutdown(reply)).await;
        done.await.context("document actor stopped before flush")
    }

    #[must_use]
    pub fn subscribe_document_changes(&self) -> DocChangedReceiver {
        self.doc_changed_ping_tx.subscribe()
    }

    #[must_use]
    pub fn subscribe_ephemeral_messages(&self) -> EphemeralMessageReceiver {
        self.ephemeral_message_tx.subscribe()
    }

    pub async fn content(&self) -> Option<document::Content> {
        let (send, recv) = oneshot::channel();
        let message = DocMessage::GetContent { response_tx: send };
        // Ignore send errors, because recv.await will fail anyway.
        let _ = self.doc_message_tx.send(message).await;
        recv.await.expect("DocumentActor task has been killed")
    }

    pub async fn apply_random_delta(&self) {
        let message = DocMessage::RandomEdit;
        self.doc_message_tx
            .send(message)
            .await
            .expect("Failed to send random edit to document task");
    }

    #[must_use]
    pub fn next_editor_id(&self) -> EditorId {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }
}

#[must_use]
pub struct Daemon {
    pub document_handle: DocumentActorHandle,
    pub address: String,
    socket_path: PathBuf,
    app_config: AppConfig,
    #[expect(dead_code)]
    // We need to store the connection manager in order to keep the connection alive.
    connection_manager: peer::ConnectionManager,
}

impl Daemon {
    // Launch the daemon. Optionally, connect to given peer.
    pub async fn new(
        app_config: AppConfig,
        init: bool,
        persist: bool,
        prompt_bool: &(dyn Fn(&str) -> Result<bool> + Send + Sync),
    ) -> Result<Self> {
        let is_host = app_config.is_host();
        let rescan = persist && (is_host || app_config.base_dir.join(".teamtype/doc").is_file());

        let document_handle = DocumentActorHandle::new(&app_config, init, is_host, persist);

        let base_dir = &app_config.base_dir;

        // Register the watcher before making the local editor socket visible.
        spawn_file_watcher(&app_config, document_handle.clone());

        // Start socket listener.
        let socket_path = base_dir
            .join(config::CONFIG_DIR)
            .join(config::DEFAULT_SOCKET_NAME);
        editor::spawn_socket_listener(&socket_path, document_handle.clone(), prompt_bool)?;

        if rescan {
            document_handle.send_message(DocMessage::RescanFiles).await;
        }

        // Start connection manager.
        let connection_manager =
            peer::ConnectionManager::new(&app_config, document_handle.clone(), base_dir)
                .await
                .expect("Failed to start connection manager");
        let address = connection_manager.secret_address();

        if app_config.emit_secret_address {
            info!(
                "\n\n\tOthers can connect by putting the following secret address in their .teamtype/config:\n\n\t{}\n",
                address
            );
        }
        if app_config.emit_join_code {
            put_secret_address_into_wormhole(address, app_config.magic_wormhole_relay.clone())
                .await;
        }
        if let Some(config::Peer::SecretAddress(ref secret_address)) = app_config.peer {
            if rescan && !init {
                connection_manager.resume(secret_address).await?;
            } else {
                connection_manager
                    .connect(secret_address.clone())
                    .await
                    .context("Failed to connect to specified peer")?;
            }
        }

        Ok(Self {
            document_handle,
            address: address.to_owned(),
            socket_path,
            app_config,
            connection_manager,
        })
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        debug!("Daemon dropped, removing socket");
        sandbox::remove_file(Path::new(&self.app_config.base_dir), &self.socket_path)
            .expect("Could not remove socket");
    }
}

// Spawn a file watcher and feed its events to the document_handle.
// In addition, a short timeout after the last event, do a full re-scan, so that we don't miss any
// file changes - the watcher isn't necessarily exhaustive.
fn spawn_file_watcher(app_config: &AppConfig, document_handle: DocumentActorHandle) {
    let mut event_rx = Watcher::spawn(app_config.clone());

    tokio::spawn(async move {
        let debounce_duration = Duration::from_millis(100);

        let debounce_timer = sleep(debounce_duration);
        // Sleep does not implement the Unpin trait, so in order to use it with select!, we have to
        // pin it first (according to the documentation https://docs.rs/tokio/latest/tokio/time/struct.Sleep.html).
        tokio::pin!(debounce_timer);

        let mut rescan_required = false;

        loop {
            tokio::select! {
                maybe_event = event_rx.recv() => {
                    if let Some(watcher_event) = maybe_event {
                        document_handle
                            .send_message(DocMessage::FromWatcher(watcher_event))
                            .await;

                        debounce_timer.as_mut().reset(Instant::now() + debounce_duration);
                        rescan_required = true;
                    } else {
                        // Watcher terminated. Seems we're shutting down.
                        return;
                    }
                }

                () = &mut debounce_timer, if rescan_required => {
                    document_handle
                        .send_message(DocMessage::RescanFiles)
                        .await;
                    rescan_required = false;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    //use crate::types::factories::*;

    mod document_actor {
        use tempfile::{TempDir, tempdir};

        use super::*;
        //use tracing_test::traced_test;

        impl DocumentActor {
            // TODO: Refactor, to reuse stuff from DocumentActorHandle constructor.
            fn setup_for_testing(directory: &TempDir) -> Self {
                // The document task will receive messages on this channel.
                let (_doc_message_tx, doc_message_rx) = mpsc::channel(1);

                // The document task will send a ping on this channel whenever it changes.
                // The sync tasks will subscribe to it, and react to it by syncing with the peers.
                let (doc_changed_ping_tx, _doc_changed_ping_rx) = broadcast::channel::<()>(1);

                // The document actor will send ephemeral messages for other peers to this channel.
                let (ephemeral_message_tx, _ephemeral_message_rx) =
                    broadcast::channel::<EphemeralMessage>(100);

                Self::new(
                    doc_message_rx,
                    doc_changed_ping_tx,
                    ephemeral_message_tx,
                    AppConfig {
                        base_dir: directory.path().to_path_buf(),
                        ..Default::default()
                    },
                    true,
                    true,
                    false,
                )
            }

            fn assert_file_content(&self, file_path: &RelativePath, content: &str) {
                assert_eq!(
                    self.current_file_content(file_path),
                    Some(document::Content::String(content.to_string())).as_ref()
                );
            }
        }

        fn setup_filesystem_for_testing() -> TempDir {
            let dir = tempdir().expect("Failed to create temp directory");
            let dir_path = dir.path();
            let file1 = dir_path.join("file1");
            let file2 = dir_path.join("file2");
            let subdir = dir_path.join("sub");
            sandbox::create_dir(dir_path, &subdir).unwrap();
            let file3 = subdir.join("file3");
            sandbox::write_file(dir_path, &file1, b"content1").unwrap();
            sandbox::write_file(dir_path, &file2, b"content2").unwrap();
            sandbox::write_file(dir_path, &file3, b"content3").unwrap();
            dir
        }

        #[test]
        fn read_contents_from_dir() {
            let dir = setup_filesystem_for_testing();
            let mut actor = DocumentActor::setup_for_testing(&dir);

            actor.read_current_content_from_dir(true);

            actor.assert_file_content(&RelativePath::new("file1"), "content1");
            actor.assert_file_content(&RelativePath::new("file2"), "content2");
            actor.assert_file_content(&RelativePath::new("sub/file3"), "content3");
        }
    }
}

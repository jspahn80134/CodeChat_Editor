// The CodeChat Editor, a word processor for software developers.<br>Copyright
// (C) 2024-2026 Bryan A. Jones.
//
// This file is part of the CodeChat Editor. The CodeChat Editor is free
// software: you can redistribute it and/or modify it under the terms of the GNU
// General Public License as published by the Free Software Foundation, either
// version 3 of the License, or (at your option) any later version.
//
// The CodeChat Editor is distributed in the hope that it will be useful, but
// WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
// FITNESS FOR A PARTICULAR PURPOSE. See the GNU General Public License for more
// details.
//
// You should have received a copy of the GNU General Public License along with
// the CodeChat Editor. If not, see
// [http://www.gnu.org/licenses](http://www.gnu.org/licenses).
//! `ide.rs` -- Provide interfaces with common IDEs
//! ===============================================
//!
//! This module bridges IDE extensions and the CodeChat Editor's core server.
//! Its central type, `CodeChatEditorServer`, starts the Actix web server in a
//! dedicated OS thread (isolating its async runtime from the IDE's own runtime)
//! and exposes a typed message-passing interface for the extension to use:
//!
//! - **`send_message_*`** methods push editor events (file opened, file
//!   changed, cursor moved, …) into the server's translation pipeline.
//! - **`get_message`** / **`get_message_timeout`** retrieve responses from the
//!   server (including synthetic timeout errors for unacknowledged messages).
//! - **`stop_server`** gracefully shuts the server down.
//!
//! All internal fields are private so that IDE extensions are forced to use
//! only this public interface, hiding the implementation details of the server.
//! The `vscode` sub-module contains IDE-specific logic. (The file watcher
//! "IDE" lives in `extensions/standalone`, since it's used only by that
//! binary.)
pub mod vscode;

// Imports
// -------
//
// ### Standard library
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
    sync::Arc,
    thread,
    time::Duration,
};

// ### Third-party
use actix_server::{Server, ServerHandle};
use log::error;
use rand::random;
use tokio::{
    runtime::Handle,
    select,
    sync::{
        Mutex,
        mpsc::{self, Receiver, Sender},
        oneshot,
    },
    task::JoinHandle,
    time::{sleep, timeout},
};

// ### Local
use crate::{
    capture::CaptureEventWire,
    ide::vscode::{VscodeRoutes, connection_id_raw_to_str, vscode_ide_core},
    processing::{CodeChatForWeb, CodeMirror, CodeMirrorDiffable, SourceFileMetadata},
    translation::{CreatedTranslationQueues, create_translation_queues},
    webserver::{
        self, CursorPosition, EditorMessage, EditorMessageContents, INITIAL_IDE_MESSAGE_ID,
        MESSAGE_ID_INCREMENT, REPLY_TIMEOUT_MS, ResultErrTypes, ResultOkTypes,
        UpdateMessageContents, WebAppState,
    },
};

// Code
// ----
//
// Using this macro is critical -- otherwise, the Actix system doesn't get
// correctly initialized, which makes calls to `actix_rt::spawn` fail. In
// addition, this ensures that the server runs in a separate thread, rather than
// depending on the extension to yield it time to run in the current thread.
#[actix_web::main]
async fn start_server(
    connection_id_raw: String,
    app_state_task: WebAppState,
    translation_queues: CreatedTranslationQueues,
    server: Server,
) -> std::io::Result<()> {
    vscode_ide_core(connection_id_raw, app_state_task, translation_queues);
    server.await
}

// Provide a class to start and stop the server. All its fields are opaque,
// since only Rust should use them.
pub struct CodeChatEditorServer {
    app_state: WebAppState,
    connection_id: String,
    server_handle: ServerHandle,
    from_ide_tx: Sender<EditorMessage>,
    to_ide_rx: Arc<Mutex<Receiver<EditorMessage>>>,
    current_id: Arc<Mutex<f64>>,
    pending_messages: Arc<Mutex<HashMap<u64, JoinHandle<()>>>>,
    expired_messages_tx: Sender<f64>,
    expired_messages_rx: Arc<Mutex<Receiver<f64>>>,
}

/// Forget a pending stop if the native call is cancelled, times out or
/// encounters a closed queue before translation acknowledges the message.
struct PendingCaptureStop<'a> {
    app_state: &'a WebAppState,
    key: (String, u64),
}

impl Drop for PendingCaptureStop<'_> {
    fn drop(&mut self) {
        self.app_state
            .capture_stops
            .lock()
            .unwrap()
            .remove(&self.key);
    }
}

impl CodeChatEditorServer {
    // Creating the server could fail, so this must return an `io::Result`.
    pub fn new() -> std::io::Result<CodeChatEditorServer> {
        let capture_spool_path = webserver::ROOT_PATH.lock().unwrap().join("capture-spool");
        Self::new_with_capture_spool(&capture_spool_path)
    }

    pub fn new_with_capture_spool(
        capture_spool_path: &Path,
    ) -> std::io::Result<CodeChatEditorServer> {
        // Start the server.
        let (server, app_state) = webserver::setup_server_with_capture_spool(
            // A port of 0 requests the OS to assign an open port.
            &SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            None,
            capture_spool_path,
            VscodeRoutes,
        )?;
        let server_handle = server.handle();

        // Start a thread to translate between this IDE and a Client.
        let connection_id_raw = random::<u64>().to_string();
        let connection_id = connection_id_raw_to_str(&connection_id_raw);
        let app_state_task = app_state.clone();
        let translation_queues = create_translation_queues(connection_id.clone(), &app_state)
            .map_err(|err| std::io::Error::other(format!("Unable to create queues: {err}")))?;
        thread::spawn(move || {
            start_server(
                connection_id_raw,
                app_state_task,
                translation_queues,
                server,
            )
        });

        // Get the IDE queues created by this task for use with the `get`/`put`
        // methods.
        let websocket_queues = app_state
            .ide_queues
            .lock()
            .map_err(|e| std::io::Error::other(format!("Unable to lock queue: {e}")))?
            .remove(&connection_id)
            .ok_or_else(|| {
                std::io::Error::other(format!("Unable to find queue named {connection_id}"))
            })?;

        let (expired_messages_tx, expired_messages_rx) = mpsc::channel(100);
        Ok(CodeChatEditorServer {
            app_state,
            connection_id,
            server_handle,
            from_ide_tx: websocket_queues.from_websocket_tx,
            to_ide_rx: Arc::new(Mutex::new(websocket_queues.to_websocket_rx)),
            // Use a unique ID for each websocket message sent. See the
            // Implementation section on Message IDs for more information.
            current_id: Arc::new(Mutex::new(INITIAL_IDE_MESSAGE_ID)),
            pending_messages: Arc::new(Mutex::new(HashMap::new())),
            expired_messages_tx,
            expired_messages_rx: Arc::new(Mutex::new(expired_messages_rx)),
        })
    }

    // This returns `None` if both the incoming-message queue and the
    // expired-message queue are closed, or the next available message
    // (an incoming message, or a synthetic timeout `Result` for an
    // unacknowledged message) otherwise.
    pub async fn get_message(&self) -> Option<EditorMessage> {
        // Get a message -- either an expired message result or an incoming
        // message.
        let mut to_ide_rx = self.to_ide_rx.lock().await;
        let mut expired_messages_rx = self.expired_messages_rx.lock().await;
        select! {
            Some(m) = to_ide_rx.recv() => {
                // Cancel the timer on this pending message.
                if let Some(task) = self.pending_messages.lock().await.remove(&m.id.to_bits()) {
                    task.abort();
                }
                // Return it.
                Some(m)
            },
            Some(id) = expired_messages_rx.recv() =>
                // Report this unacknowledged message.
                Some(
                    EditorMessage {
                        id,
                        message: EditorMessageContents::Result(Err(webserver::ResultErrTypes::MessageTimeout(id)))
                    }
                ),
            else => None,
        }
    }

    // Like `get_message`, but with a timeout.
    pub async fn get_message_timeout(&self, timeout: Duration) -> Option<EditorMessage> {
        select! {
            () = sleep(timeout) => None,
            v = self.get_message() => v
        }
    }

    async fn next_message_id(
        &self,
        // The next unused transport ID for this IDE connection.
    ) -> f64 {
        let mut id = self.current_id.lock().await;
        let old_id = *id;
        *id += MESSAGE_ID_INCREMENT;
        old_id
    }

    // Send the provided message contents; add in an ID and add this to the list
    // of pending messages. This produces a timeout if a matching `Result`
    // message isn't received with the timeout.
    async fn send_message_timeout(
        &self,
        editor_message_contents: EditorMessageContents,
    ) -> std::io::Result<f64> {
        let id = self.next_message_id().await;
        // Build the resulting message to send.
        let editor_message = EditorMessage {
            id,
            message: editor_message_contents,
        };

        // Start a timeout in case the message isn't acknowledged.
        let expired_messages_tx = self.expired_messages_tx.clone();
        // Important: there's already a Tokio runtime since this is an async
        // function. Use that to spawn a new task; there's not an Actix
        // System/Arbiter running in this thread.
        let waiting_task = Handle::current().spawn(async move {
            sleep(REPLY_TIMEOUT_MS).await;
            // Since the websocket failed to send a `Result`, produce a timeout
            // `Result` for it.
            if let Err(err) = expired_messages_tx.send(id).await {
                error!("Error -- unable to send expired message: {err}");
            }
        });
        // Add this to the list of pending message.
        self.pending_messages
            .lock()
            .await
            .insert(editor_message.id.to_bits(), waiting_task);

        self.send_message_raw(editor_message).await?;
        Ok(id)
    }

    // Send a message with no timeout or other additional steps.
    async fn send_message_raw(&self, editor_message: EditorMessage) -> std::io::Result<()> {
        self.from_ide_tx
            .send(editor_message)
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))
    }

    pub async fn send_message_opened(&self, hosted_in_ide: bool) -> std::io::Result<f64> {
        self.send_message_timeout(EditorMessageContents::Opened(webserver::IdeType::VSCode(
            hosted_in_ide,
        )))
        .await
    }

    pub async fn send_capture_event(
        &self,
        // Snapshot of the event observed by the IDE.
        capture_event: CaptureEventWire,
        // The transport ID, also present in the normal Result message.
    ) -> std::io::Result<f64> {
        let ends_recording = capture_event.ends_recording();
        let message = EditorMessageContents::Capture(Box::new(capture_event));
        if !ends_recording {
            return self.send_message_timeout(message).await;
        }

        // Only the outer stop allows the IDE to change the service or token.
        // A successful enqueue alone leaves translation free to spool earlier
        // messages under those new credentials. Wait for the stop directly
        // instead of consuming Result messages intended for the IDE.
        let id = self.next_message_id().await;
        let pending = PendingCaptureStop {
            app_state: &self.app_state,
            key: (self.connection_id.clone(), id.to_bits()),
        };
        let (done, processed) = oneshot::channel();
        self.app_state
            .capture_stops
            .lock()
            .unwrap()
            .insert(pending.key.clone(), done);
        timeout(REPLY_TIMEOUT_MS, async {
            self.send_message_raw(EditorMessage { id, message }).await?;
            processed
                .await
                .map_err(|_| std::io::Error::other("Capture stop cancelled"))?;
            Ok(id)
        })
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "Capture stop timed out"))?
    }

    #[must_use]
    pub fn capture_status(&self) -> crate::capture::CaptureStatus {
        webserver::capture_status(&self.app_state)
    }

    pub fn configure_capture_service(
        &self,
        base_url: &str,
        token: Option<String>,
    ) -> Result<(), String> {
        self.app_state
            .capture
            .as_ref()
            .ok_or_else(|| "Capture worker is not available".to_string())?
            .configure_service(base_url, token)
    }

    pub fn clear_capture_token(&self) -> Result<(), String> {
        self.app_state
            .capture
            .as_ref()
            .ok_or_else(|| "Capture worker is not available".to_string())?
            .clear_token();
        Ok(())
    }

    pub fn check_capture_service_status(
        &self,
    ) -> Result<crate::capture::CaptureServiceStatusResponse, String> {
        self.app_state
            .capture
            .as_ref()
            .ok_or_else(|| "Capture worker is not available".to_string())?
            .check_service_status()
    }

    // Send a `CurrentFile` message. The other parameter (true if text/false if
    // binary/None if ignored) is ignored by the server, so it's always sent as
    // `None`.
    pub async fn send_message_current_file(&self, url: String) -> std::io::Result<f64> {
        self.send_message_timeout(EditorMessageContents::CurrentFile(url, None))
            .await
    }

    // Send an `Update` message, optionally with plain text (instead of a diff)
    // containing the source code from the IDE.
    pub async fn send_message_update_plain(
        &self,
        file_path: String,
        // `null` to send no source code; a string to send the source code.
        option_contents: Option<(String, f64)>,
        cursor_position: Option<u32>,
        scroll_position: Option<f64>,
    ) -> std::io::Result<f64> {
        self.send_message_timeout(EditorMessageContents::Update(UpdateMessageContents {
            file_path,
            cursor_position: cursor_position.map(CursorPosition::Line),
            scroll_position,
            is_re_translation: false,
            contents: option_contents.map(|contents| CodeChatForWeb {
                metadata: SourceFileMetadata {
                    // The IDE doesn't need to provide the `mode`; this will
                    // determined by the server.
                    mode: String::new(),
                },
                source: CodeMirrorDiffable::Plain(CodeMirror {
                    doc: contents.0,
                    doc_blocks: vec![],
                }),
                version: contents.1,
            }),
        }))
        .await
    }

    /// Send either an Ok(Void) or an Error result to the Client.
    pub async fn send_result(
        &self,
        id: f64,
        message_result: Option<ResultErrTypes>,
    ) -> std::io::Result<()> {
        let editor_message = EditorMessage {
            id,
            message: webserver::EditorMessageContents::Result(
                if let Some(message_result) = message_result {
                    Err(message_result)
                } else {
                    Ok(ResultOkTypes::Void)
                },
            ),
        };
        self.send_message_raw(editor_message).await
    }

    pub async fn send_result_loadfile(
        &self,
        id: f64,
        load_file: Option<(String, f64)>,
    ) -> std::io::Result<()> {
        self.send_message_raw(EditorMessage {
            id,
            message: EditorMessageContents::Result(Ok(ResultOkTypes::LoadFile(load_file))),
        })
        .await
    }

    // This returns after the server shuts down.
    pub async fn stop_server(&self) {
        self.server_handle.stop(true).await;
        // Since the server is closing, don't report any expired message.
        self.expired_messages_rx.lock().await.close();
        // Stop all running timers, now that no new messages will arrive.
        for (_id, join_handle) in self.pending_messages.lock().await.drain() {
            join_handle.abort();
        }
    }
}

// Tests
// -----
#[cfg(test)]
mod tests {
    use std::{fs, mem, pin::pin};

    use futures::FutureExt;
    use serde_json::{Value, json};
    use tokio::sync::mpsc;

    use super::{CodeChatEditorServer, EditorMessageContents, REPLY_TIMEOUT_MS, webserver};
    use crate::capture::CaptureEventWire;

    fn session_end(
        // Either a documentation boundary or an outer stop.
        data: &Value,
        // A synthetic event without a participant token or file contents.
    ) -> CaptureEventWire {
        serde_json::from_value(json!({
            "user_id": "participant",
            "event_type": "session_end",
            "data": data,
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn capture_stop_waits_for_translation_without_reading_ide_replies() {
        webserver::set_root_path(&webserver::test_root_path()).unwrap();
        let spool = assert_fs::TempDir::new().unwrap();
        let mut server = CodeChatEditorServer::new_with_capture_spool(spool.path()).unwrap();
        server.send_message_opened(true).await.unwrap();
        server.get_message_timeout(REPLY_TIMEOUT_MS).await.unwrap();
        let html = server.get_message_timeout(REPLY_TIMEOUT_MS).await.unwrap();
        assert!(matches!(html.message, EditorMessageContents::ClientHtml(_)));
        server.send_result(html.id, None).await.unwrap();
        server
            .configure_capture_service("https://old.invalid", None)
            .unwrap();

        // Hold the IDE queue so completion cannot depend on scheduler timing.
        let (tx, mut held) = mpsc::channel(3);
        let translator = mem::replace(&mut server.from_ide_tx, tx);
        let doc = server.send_capture_event(session_end(&json!({"mode": "doc"})));
        let doc_id = doc.now_or_never().expect("queued").unwrap();
        let mut ids = vec![doc_id];
        for control_only in [false, true] {
            let mut stop = pin!(server.send_capture_event(session_end(&json!({
                "mode": "vscode_extension",
                "capture_active": false,
                "capture_control_only": control_only
            }))));
            assert!(futures::poll!(&mut stop).is_pending());
            while let Ok(message) = held.try_recv() {
                translator.send(message).await.unwrap();
            }
            ids.push(stop.await.unwrap());
        }
        server
            .configure_capture_service("https://new.invalid", None)
            .unwrap();
        let rows = fs::read_dir(spool.path())
            .unwrap()
            .map(|row| row.unwrap().path())
            .filter(|path| path.is_file())
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 2);
        for row in rows {
            let record: Value = serde_json::from_slice(&fs::read(row).unwrap()).unwrap();
            assert_eq!(
                record["identity"]["service_base_url"],
                "https://old.invalid"
            );
            assert_ne!(record["event"]["data"]["capture_control_only"], true);
        }
        // The extension's message loop still receives every Result in order.
        for id in ids {
            let reply = server.get_message_timeout(REPLY_TIMEOUT_MS).await.unwrap();
            assert_eq!(reply.id, id);
            assert!(matches!(
                reply.message,
                EditorMessageContents::Result(Ok(_))
            ));
        }
        // Abandoned native calls and closed transports leave no waiters.
        let stop = || server.send_capture_event(session_end(&json!({})));
        assert!(stop().now_or_never().is_none());
        assert!(server.app_state.capture_stops.lock().unwrap().is_empty());
        drop(held);
        assert!(stop().await.is_err());
        assert!(server.app_state.capture_stops.lock().unwrap().is_empty());
        server.stop_server().await;
    }
}

//! Multi-session lifecycle, durable Store commit-before-Ack loop, SEP-3415 event feeds,
//! and concurrent async Inbox reader.

use crate::cli::DaemonSocket;
use crate::daemon::{self, DaemonClient, DaemonReader, DaemonWriter};
use crate::durlog::{
    blocking_io, cursor_path, gen_uuid, load_cursor, save_cursor, store_path, DurLog, StoreCache,
};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
// no-poll: Instant bounds client-requested wait_seconds on roger_inbox and roger_registered.
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

const MAX_RING_EVENTS: usize = 256;

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Reader side of one session's Store, tracking `.cursor` across `roger_inbox` calls.
pub struct AsyncInbox {
    pos_file: PathBuf,
    cache: Arc<Mutex<StoreCache>>,
    consumed: tokio::sync::Mutex<Option<String>>,
    arrived: Notify,
    closed: AtomicBool,
}

impl AsyncInbox {
    pub fn open(store: &Path) -> io::Result<Self> {
        let cache = Arc::new(Mutex::new(blocking_io(|| StoreCache::open(store))?));
        Self::with_cache(store, cache)
    }

    pub fn with_cache(store: &Path, cache: Arc<Mutex<StoreCache>>) -> io::Result<Self> {
        let pos_file = cursor_path(store);
        let consumed = blocking_io(|| load_cursor(&pos_file))?;
        Ok(Self {
            pos_file,
            cache,
            consumed: tokio::sync::Mutex::new(consumed),
            arrived: Notify::new(),
            closed: AtomicBool::new(false),
        })
    }

    pub fn notify(&self) {
        self.arrived.notify_waiters();
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.arrived.notify_waiters();
    }

    pub async fn read(
        &self,
        limit: usize,
        wait: Duration,
        peek: bool,
    ) -> io::Result<(Vec<Value>, Option<String>)> {
        // no-poll: bounds client-requested wait_seconds; Store commit notification ends the wait.
        let deadline = Instant::now() + wait;
        let mut consumed = self.consumed.lock().await;
        loop {
            let notified = self.arrived.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let cache = Arc::clone(&self.cache);
            let consumed_cur = consumed.clone();
            let page = blocking_io(move || -> io::Result<Vec<Value>> {
                let mut guard = cache.lock().unwrap();
                guard.refresh()?;
                Ok(guard.entries_after(consumed_cur.as_deref(), limit))
            })?;
            if !page.is_empty() {
                let last = page
                    .last()
                    .and_then(|e| e.get("record"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if !peek {
                    if let Some(last_rec) = &last {
                        let pos_file = self.pos_file.clone();
                        let rec = last_rec.clone();
                        blocking_io(move || save_cursor(&pos_file, &rec))?;
                        *consumed = Some(last_rec.clone());
                    }
                }
                return Ok((page, last));
            }
            if self.closed.load(Ordering::SeqCst) {
                return Ok((Vec::new(), None));
            }
            // no-poll: computes remaining wait_seconds budget; never scans on an interval.
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok((Vec::new(), None));
            }
            // no-poll: bounded wait on Store notification for wait_seconds.
            let _ = tokio::time::timeout(left, notified).await;
        }
    }
}

#[derive(Default)]
struct RegistrationState {
    confirmed: bool,
    superseded: Option<Value>,
}

pub struct EventFeed<T> {
    pub items: Vec<(u64, T)>,
    pub next_seq: u64,
}

impl<T> Default for EventFeed<T> {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            next_seq: 0,
        }
    }
}

impl<T> EventFeed<T> {
    pub fn push(&mut self, item: T) -> u64 {
        let seq = self.next_seq + 1;
        self.next_seq = seq;
        self.items.push((seq, item));
        if self.items.len() > MAX_RING_EVENTS {
            let drain = self.items.len() - MAX_RING_EVENTS;
            self.items.drain(..drain);
        }
        seq
    }
}

#[derive(Clone)]
pub struct NoticeItem {
    pub at_ms: i64,
    pub data: Value,
}

struct StoreGate {
    closing: bool,
    store: Option<DurLog>,
}

pub struct GatewaySession {
    pub session_id: String,
    pub address: String,
    pub socket: DaemonSocket,
    /// Persistent request connection to the host daemon, separate from the registered stream.
    pub client: DaemonClient,
    pub groups: bool,
    pub store_path: PathBuf,
    pub inbox: Arc<AsyncInbox>,
    pub store_cache: Arc<Mutex<StoreCache>>,
    reg_state: Mutex<RegistrationState>,
    reg_wait_notify: Notify,
    pub mail_seq: AtomicU64,
    pub mail_notify: Arc<Notify>,
    pub board_feed: Mutex<EventFeed<NoticeItem>>,
    pub board_notify: Arc<Notify>,
    pub reg_feed: Mutex<EventFeed<NoticeItem>>,
    pub reg_notify: Arc<Notify>,
    pub closed: AtomicBool,
    watching: AtomicBool,
    store_gate: Mutex<StoreGate>,
    daemon_writer: DaemonWriter,
    reader_task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl GatewaySession {
    /// Wait up to `wait` for coordinator `registered` confirmation or a `superseded` notice.
    pub async fn registered_status(&self, wait: Duration) -> (bool, Option<Value>) {
        // no-poll: bounds client-requested wait_seconds on roger_registered; notice arrival ends wait.
        let deadline = Instant::now() + wait;
        loop {
            let notified = self.reg_wait_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            {
                let st = self.reg_state.lock().unwrap();
                if st.confirmed || st.superseded.is_some() {
                    return (
                        st.confirmed && st.superseded.is_none(),
                        st.superseded.clone(),
                    );
                }
            }
            if self.closed.load(Ordering::SeqCst) {
                let st = self.reg_state.lock().unwrap();
                return (
                    st.confirmed && st.superseded.is_none(),
                    st.superseded.clone(),
                );
            }
            // no-poll: computes remaining wait_seconds budget; never scans on an interval.
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                let st = self.reg_state.lock().unwrap();
                return (
                    st.confirmed && st.superseded.is_none(),
                    st.superseded.clone(),
                );
            }
            // no-poll: bounded wait on registration notification for wait_seconds.
            let _ = tokio::time::timeout(left, notified).await;
        }
    }

    pub async fn ensure_watch(&self) -> io::Result<()> {
        if self.watching.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let mut msg = Map::new();
        msg.insert("type".into(), Value::String("watch".into()));
        msg.insert("req".into(), Value::Number(1.into()));
        if let Err(e) = self.daemon_writer.send(&Value::Object(msg)).await {
            self.watching.store(false, Ordering::SeqCst);
            return Err(e);
        }
        Ok(())
    }

    /// Tear down an older session for the same Address during re-registration:
    /// closes streams, releases the Store file lock immediately, and disconnects from the
    /// daemon WITHOUT sending `unregister` (since the Address is immediately re-registering).
    pub async fn shutdown_for_reinit(&self) {
        {
            let mut gate = self.store_gate.lock().unwrap();
            gate.closing = true;
            let _ = gate.store.take();
        }
        self.signal_closed();
        let _ = self.daemon_writer.shutdown().await;
        if let Some(handle) = self.reader_task.lock().await.take() {
            // no-poll: bounded wait for reader task shutdown.
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }
    }

    /// Tear down on `roger_unregister`: send `unregister`, close streams, release Store lock,
    /// and remove empty Store/Cursor files if 0 entries were ever written.
    pub async fn close_and_unregister(&self) {
        {
            let mut gate = self.store_gate.lock().unwrap();
            gate.closing = true;
            let _ = gate.store.take();
        }
        let mut unreg = Map::new();
        unreg.insert("type".into(), Value::String("unregister".into()));
        let _ = self.daemon_writer.send(&Value::Object(unreg)).await;
        let _ = self.daemon_writer.shutdown().await;
        self.signal_closed();
        if let Some(handle) = self.reader_task.lock().await.take() {
            // no-poll: bounded wait for reader task shutdown.
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }
        let store_path = self.store_path.clone();
        let cache = Arc::clone(&self.store_cache);
        blocking_io(move || {
            if cache.lock().unwrap().is_empty().unwrap_or(false) {
                let _ = std::fs::remove_file(&store_path);
                let _ = std::fs::remove_file(cursor_path(&store_path));
            }
        });
    }

    fn signal_closed(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.mail_notify.notify_waiters();
        self.board_notify.notify_waiters();
        self.reg_notify.notify_waiters();
        self.inbox.close();
        self.reg_wait_notify.notify_waiters();
    }
}

struct RegistryMaps {
    by_id: HashMap<String, Arc<GatewaySession>>,
    id_by_address: HashMap<String, String>,
}

pub struct SessionManager {
    socket: DaemonSocket,
    store_dir: PathBuf,
    groups: bool,
    #[cfg(feature = "test-hooks")]
    hold_before_ack: Option<PathBuf>,
    init_lock: tokio::sync::Mutex<()>,
    maps: Mutex<RegistryMaps>,
}

pub struct RegisterParams {
    pub address: Option<String>,
    pub label: Option<String>,
    pub declared: Option<String>,
    /// Ask the host daemon for committed Board changes, forwarded over
    /// `roger.board` event streams.
    pub watch: bool,
}

impl SessionManager {
    pub fn new(
        socket: DaemonSocket,
        store_dir: PathBuf,
        groups: bool,
        #[cfg(feature = "test-hooks")] hold_before_ack: Option<PathBuf>,
    ) -> Arc<Self> {
        Arc::new(Self {
            socket,
            store_dir,
            groups,
            #[cfg(feature = "test-hooks")]
            hold_before_ack,
            init_lock: tokio::sync::Mutex::new(()),
            maps: Mutex::new(RegistryMaps {
                by_id: HashMap::new(),
                id_by_address: HashMap::new(),
            }),
        })
    }

    pub fn groups(&self) -> bool {
        self.groups
    }

    pub fn get(&self, session_handle: &str) -> Option<Arc<GatewaySession>> {
        self.maps.lock().unwrap().by_id.get(session_handle).cloned()
    }

    pub async fn unregister(&self, session_handle: &str) -> Option<String> {
        let removed = {
            let mut maps = self.maps.lock().unwrap();
            let session = maps.by_id.remove(session_handle)?;
            if maps
                .id_by_address
                .get(&session.address)
                .is_some_and(|id| id == session_handle)
            {
                maps.id_by_address.remove(&session.address);
            }
            session
        };
        let address = removed.address.clone();
        removed.close_and_unregister().await;
        Some(address)
    }

    pub async fn unregister_by_address(&self, address: &str) -> Option<String> {
        let handle = {
            let maps = self.maps.lock().unwrap();
            maps.id_by_address.get(address).cloned()
        }?;
        self.unregister(&handle).await
    }

    /// Return the live session for `address`, or register it on demand without
    /// tearing down an already-active session for that same `Address`.
    pub async fn get_or_register_bound(
        self: &Arc<Self>,
        address: &str,
        label: Option<&str>,
        watch: bool,
    ) -> io::Result<Arc<GatewaySession>> {
        if let Some(existing) = {
            let maps = self.maps.lock().unwrap();
            maps.id_by_address
                .get(address)
                .and_then(|id| maps.by_id.get(id).cloned())
        } {
            if watch {
                existing.ensure_watch().await?;
            }
            return Ok(existing);
        }
        let _guard = self.init_lock.lock().await;
        if let Some(existing) = {
            let maps = self.maps.lock().unwrap();
            maps.id_by_address
                .get(address)
                .and_then(|id| maps.by_id.get(id).cloned())
        } {
            if watch {
                existing.ensure_watch().await?;
            }
            return Ok(existing);
        }
        self.register_locked(RegisterParams {
            address: Some(address.to_string()),
            label: label.map(str::to_string),
            declared: None,
            watch,
        })
        .await
    }

    /// Register or reattach a session handle, cleanly dropping any older session in this
    /// gateway process that holds the same `Address` before opening the durable Store.
    pub async fn register(
        self: &Arc<Self>,
        params: RegisterParams,
    ) -> io::Result<Arc<GatewaySession>> {
        let _guard = self.init_lock.lock().await;
        self.register_locked(params).await
    }

    async fn register_locked(
        self: &Arc<Self>,
        params: RegisterParams,
    ) -> io::Result<Arc<GatewaySession>> {
        let address = match params.address.filter(|a| !a.is_empty()) {
            Some(a) => a,
            None => blocking_io(gen_uuid)?,
        };

        let prior = {
            let mut maps = self.maps.lock().unwrap();
            if let Some(old_id) = maps.id_by_address.remove(&address) {
                maps.by_id.remove(&old_id)
            } else {
                None
            }
        };
        if let Some(old_session) = prior {
            old_session.shutdown_for_reinit().await;
        }

        let session_id = format!("rw_{}", blocking_io(gen_uuid)?);
        let s_path = store_path(&self.store_dir, &address);

        let s_path_open = s_path.clone();
        let (store, records, store_cache) = blocking_io(move || -> io::Result<_> {
            let (store, mut replay) = DurLog::open(&s_path_open)?;
            let mut records = HashMap::new();
            let mut initial_entries = Vec::new();
            for line in &mut replay {
                let line = line?;
                if let Ok(v) = serde_json::from_str::<Value>(&line) {
                    if let (Some(mail), Some(record)) = (
                        v.get("mail").and_then(Value::as_str),
                        v.get("record").and_then(Value::as_str),
                    ) {
                        records.insert(mail.to_string(), record.to_string());
                        initial_entries.push(v);
                    }
                }
            }
            let cache = StoreCache::from_replayed(&s_path_open, replay.offset(), initial_entries)?;
            Ok((store, records, Arc::new(Mutex::new(cache))))
        })?;

        let inbox = Arc::new(AsyncInbox::with_cache(&s_path, Arc::clone(&store_cache))?);
        let (daemon_reader, daemon_writer) = daemon::connect(&self.socket).await?;
        let mut reg_msg = Map::new();
        reg_msg.insert("type".into(), Value::String("register".into()));
        reg_msg.insert("session".into(), Value::String(address.clone()));
        if let Some(label) = &params.label {
            reg_msg.insert("label".into(), Value::String(label.clone()));
        }
        if let Some(declared) = &params.declared {
            reg_msg.insert("declared".into(), Value::String(declared.clone()));
        }
        reg_msg.insert("confirm_register".into(), Value::Bool(true));
        reg_msg.insert("notify_superseded".into(), Value::Bool(true));
        if params.watch {
            reg_msg.insert("watch".into(), Value::Bool(true));
        }
        daemon_writer.send(&Value::Object(reg_msg)).await?;

        let session = Arc::new(GatewaySession {
            session_id: session_id.clone(),
            address: address.clone(),
            socket: self.socket.clone(),
            client: DaemonClient::new(self.socket.clone()),
            groups: self.groups,
            store_path: s_path,
            inbox,
            store_cache,
            reg_state: Mutex::new(RegistrationState::default()),
            reg_wait_notify: Notify::new(),
            mail_seq: AtomicU64::new(0),
            mail_notify: Arc::new(Notify::new()),
            board_feed: Mutex::new(EventFeed::default()),
            board_notify: Arc::new(Notify::new()),
            reg_feed: Mutex::new(EventFeed::default()),
            reg_notify: Arc::new(Notify::new()),
            closed: AtomicBool::new(false),
            watching: AtomicBool::new(params.watch),
            store_gate: Mutex::new(StoreGate {
                closing: false,
                store: Some(store),
            }),
            daemon_writer,
            reader_task: tokio::sync::Mutex::new(None),
        });

        let weak_mgr = Arc::downgrade(self);
        let session_for_task = Arc::clone(&session);
        #[cfg(feature = "test-hooks")]
        let hold_marker = self.hold_before_ack.clone();
        let handle = tokio::spawn(async move {
            reader_loop(
                session_for_task,
                daemon_reader,
                records,
                weak_mgr,
                #[cfg(feature = "test-hooks")]
                hold_marker,
            )
            .await;
        });
        *session.reader_task.lock().await = Some(handle);

        {
            let mut maps = self.maps.lock().unwrap();
            maps.id_by_address
                .insert(address.clone(), session_id.clone());
            maps.by_id.insert(session_id, Arc::clone(&session));
        }

        Ok(session)
    }

    fn remove_if_active(&self, session_id: &str, address: &str) {
        let mut maps = self.maps.lock().unwrap();
        if maps.by_id.remove(session_id).is_some()
            && maps
                .id_by_address
                .get(address)
                .is_some_and(|id| id == session_id)
        {
            maps.id_by_address.remove(address);
        }
    }
}

/// The next Record number: one past the highest existing `r-N`, so gaps never reuse an id.
fn next_record_after(records: &HashMap<String, String>) -> u64 {
    records
        .values()
        .filter_map(|r| r.strip_prefix("r-")?.parse::<u64>().ok())
        .max()
        .unwrap_or(0)
        + 1
}

async fn reader_loop(
    session: Arc<GatewaySession>,
    mut reader: DaemonReader,
    mut records: HashMap<String, String>,
    manager: Weak<SessionManager>,
    #[cfg(feature = "test-hooks")] hold_before_ack: Option<PathBuf>,
) {
    let mut next_record = next_record_after(&records);
    let mut req = 0i64;

    while let Ok(Some(v)) = reader.next_value().await {
        if session.store_gate.lock().unwrap().closing {
            continue;
        }
        let Ok(msg_type) = daemon::field(&v, "type") else {
            break;
        };
        match msg_type {
            "deliver" => {
                let (Ok(mail), Ok(from), Ok(body)) = (
                    daemon::field(&v, "mail"),
                    daemon::field(&v, "from"),
                    daemon::field(&v, "body"),
                ) else {
                    break;
                };
                let mail = mail.to_string();
                let record = match records.get(&mail) {
                    Some(existing) => existing.clone(),
                    None => {
                        let kind = daemon::kind_of(&v);
                        let headers = daemon::headers_of(&v);
                        let candidate = format!("r-{next_record}");
                        let mut entry = Map::new();
                        entry.insert("record".into(), Value::String(candidate.clone()));
                        entry.insert("mail".into(), Value::String(mail.clone()));
                        entry.insert("from".into(), Value::String(from.to_string()));
                        entry.insert("body".into(), Value::String(body.to_string()));
                        entry.insert("kind".into(), Value::String(kind));
                        entry.insert("headers".into(), headers);
                        for key in ["group", "article"] {
                            if let Some(value) = v.get(key) {
                                entry.insert(key.into(), value.clone());
                            }
                        }
                        entry.insert("stored_at_ms".into(), Value::Number(now_ms().into()));
                        let entry_val = Value::Object(entry);
                        let Ok(line) = serde_json::to_string(&entry_val) else {
                            break;
                        };

                        let committed = blocking_io(|| {
                            let mut gate = session.store_gate.lock().unwrap();
                            if gate.closing {
                                return Ok(false);
                            }
                            let Some(store) = gate.store.as_mut() else {
                                return Ok(false);
                            };
                            let span = store.append_at(&line)?;
                            session
                                .store_cache
                                .lock()
                                .unwrap()
                                .push_appended(entry_val, span)?;
                            Ok::<bool, io::Error>(true)
                        });
                        match committed {
                            Ok(true) => {
                                next_record += 1;
                                records.insert(mail.clone(), candidate.clone());
                                session.mail_seq.fetch_add(1, Ordering::SeqCst);
                                session.inbox.notify();
                                session.mail_notify.notify_waiters();
                                candidate
                            }
                            Ok(false) => continue,
                            Err(e) => {
                                let _ = writeln!(
                                    io::stderr().lock(),
                                    "roger-mcp-gateway: Store append failed for {}: {e}",
                                    session.address
                                );
                                break;
                            }
                        }
                    }
                };

                #[cfg(feature = "test-hooks")]
                if let Some(marker) = &hold_before_ack {
                    if !marker.exists() {
                        let marker = marker.clone();
                        let wrote = blocking_io(move || -> io::Result<()> {
                            let mut f = std::fs::File::create(&marker)?;
                            f.write_all(b"held\n")?;
                            f.sync_all()
                        });
                        if wrote.is_ok() {
                            std::future::pending::<()>().await;
                        }
                    }
                }

                req += 1;
                let mut ack = Map::new();
                ack.insert("type".into(), Value::String("ack".into()));
                ack.insert("req".into(), Value::Number(req.into()));
                ack.insert("mail".into(), Value::String(mail));
                ack.insert("record".into(), Value::String(record));
                if session
                    .daemon_writer
                    .send(&Value::Object(ack))
                    .await
                    .is_err()
                {
                    break;
                }
            }
            "registered" => {
                session.reg_state.lock().unwrap().confirmed = true;
                session.reg_wait_notify.notify_waiters();

                let at = now_ms();
                let mut data = Map::new();
                data.insert("event".into(), Value::String("registered".into()));
                data.insert("session".into(), Value::String(session.address.clone()));
                data.insert("at_ms".into(), Value::Number(at.into()));
                session.reg_feed.lock().unwrap().push(NoticeItem {
                    at_ms: at,
                    data: Value::Object(data),
                });
                session.reg_notify.notify_waiters();
            }
            "superseded" => {
                let (Ok(sess_name), Ok(host)) =
                    (daemon::field(&v, "session"), daemon::field(&v, "host"))
                else {
                    continue;
                };
                let at_ms = v.get("at_ms").cloned().unwrap_or(Value::Null);

                let mut tool_notice = Map::new();
                tool_notice.insert("type".into(), Value::String("superseded".into()));
                tool_notice.insert("session".into(), Value::String(sess_name.to_string()));
                tool_notice.insert("host".into(), Value::String(host.to_string()));
                tool_notice.insert("at_ms".into(), at_ms.clone());
                let tool_notice_val = Value::Object(tool_notice);

                let _ = writeln!(
                    io::stderr().lock(),
                    "SUPERSEDED {}: client should stop sending as this Address, notify its supervisor/user, and not automatically re-register",
                    serde_json::to_string(&tool_notice_val).unwrap_or_default()
                );

                session.reg_state.lock().unwrap().superseded = Some(tool_notice_val);
                session.reg_wait_notify.notify_waiters();

                let at = at_ms.as_i64().unwrap_or_else(now_ms);
                let mut data = Map::new();
                data.insert("event".into(), Value::String("superseded".into()));
                data.insert("session".into(), Value::String(sess_name.to_string()));
                data.insert("host".into(), Value::String(host.to_string()));
                if !at_ms.is_null() {
                    data.insert("at_ms".into(), at_ms);
                }
                session.reg_feed.lock().unwrap().push(NoticeItem {
                    at_ms: at,
                    data: Value::Object(data),
                });
                session.reg_notify.notify_waiters();
            }
            // A committed Board change; the host daemon sends it only because
            // this session asked. An observation, not Mail: no Store, no Ack.
            "board_event" => {
                let mut params = match v {
                    Value::Object(map) => map,
                    _ => continue,
                };
                params.shift_remove("type");
                let at = params
                    .get("at_ms")
                    .and_then(Value::as_i64)
                    .unwrap_or_else(now_ms);
                session.board_feed.lock().unwrap().push(NoticeItem {
                    at_ms: at,
                    data: Value::Object(params),
                });
                session.board_notify.notify_waiters();
            }
            _ => {}
        }
    }

    // Daemon connection closed or session shut down: drop Store lock and finish streams.
    {
        let mut gate = session.store_gate.lock().unwrap();
        gate.closing = true;
        let _ = gate.store.take();
    }
    session.signal_closed();
    if let Some(mgr) = manager.upgrade() {
        mgr.remove_if_active(&session.session_id, &session.address);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_record_follows_highest_existing() {
        let mut records = HashMap::new();
        assert_eq!(next_record_after(&records), 1);
        records.insert("m1".to_string(), "r-1".to_string());
        records.insert("m7".to_string(), "r-7".to_string());
        assert_eq!(next_record_after(&records), 8);
    }
}

//! Retirement is local IPC only. Do not take a path from an IPC request.
use super::*;
use crate::peer_db::{db_err, decode};
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::fs;

fn conflict(why: &str) -> Reject {
    Reject::new(Code::Conflict, why)
}

// Inspect existing tables without initializing or migrating a client database.
fn check_store(path: &std::path::Path, force: bool) -> Result<(), Reject> {
    if !path.try_exists()? {
        return Ok(());
    }
    let db = Database::open(path).map_err(db_err)?;
    let txn = db.begin_read().map_err(db_err)?;
    for name in ["PENDING_SENDS", "PENDING_OPS"] {
        let table = TableDefinition::<(&str, u64), &[u8]>::new(name);
        if !txn
            .open_table(table)
            .map_err(db_err)?
            .is_empty()
            .map_err(db_err)?
        {
            return Err(conflict("pending local outbound custody"));
        }
    }
    if !force {
        let inbox = TableDefinition::<u64, &[u8]>::new("INBOX_LOCAL");
        for row in txn
            .open_table(inbox)
            .map_err(db_err)?
            .iter()
            .map_err(db_err)?
        {
            let item = decode(row.map_err(db_err)?.1.value())?;
            if item.get("ack_confirmed").and_then(Value::as_bool) != Some(true) {
                return Err(conflict("unacknowledged local mail"));
            }
        }
    }
    Ok(())
}

pub(super) async fn remove(
    node: &Arc<Node>,
    session: &Session,
    frame: &Value,
    req: i64,
) -> Result<Value, Reject> {
    let id = req_str(frame, "client")?;
    roger_wire::wire::check_id32(id, "client")?;
    if session.client().is_some_and(|c| c.id32() != id) {
        return Err(unauthorized("cannot unenroll another client"));
    }
    let force = frame.get("force").and_then(Value::as_bool) == Some(true);
    let before = frame.get("before_ms").and_then(Value::as_i64);
    let base = node.data_dir.join("clients").join(id);
    fs::create_dir_all(base.parent().unwrap())?;
    let lock_path = base.with_extension("lock");
    let lock =
        crate::sys::lock_exclusive(&lock_path).map_err(|_| conflict("client store in use"))?;
    let db = base.with_extension("redb");
    check_store(&db, force)?;
    {
        // Enrollment and presence registration share this critical section. ACP
        // listeners are removed before their session releases presence.
        let presence = node.presence.lock().unwrap();
        if presence.contains_key(id) {
            return Err(conflict("identity has an active session"));
        }
        node.db().unenroll_client(id, force, before)?;
    }
    let publication = node.publish_board().await;
    for path in [base.with_extension("key"), db] {
        if let Err(e) = fs::remove_file(path)
            && e.kind() != io::ErrorKind::NotFound
        {
            return Err(e.into());
        }
    }
    drop(lock);
    fs::remove_file(lock_path)?;
    publication?;
    Ok(obj(vec![
        ("type", Value::str("unenrolled")),
        ("client", Value::str(id)),
        ("req", Value::Int(req)),
    ]))
}

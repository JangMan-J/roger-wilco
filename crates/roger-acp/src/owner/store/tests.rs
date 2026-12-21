use super::*;
use redb::ReadableTableMetadata;
use std::{sync::Barrier, thread};

fn row(store: &Store, name: &str) -> Value {
    let txn = store.client.database().begin_read().unwrap();
    let meta = txn.open_table(META).unwrap();
    serde_json::from_slice(meta.get(name).unwrap().unwrap().value()).unwrap()
}

fn actor(store: &Store) -> KeyChain {
    SecretIdentity::create_client(store.client.home_peer())
        .unwrap()
        .chain()
        .clone()
}

fn stamp(serial: u64, bound: bool) -> Option<Registration> {
    Some(Registration {
        serial,
        provider: "read".into(),
        sid: bound.then(|| "sid".into()),
    })
}

#[test]
fn concurrent_claim_has_one_winner_and_stale_release_cannot_evict_successor() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), "profile", "epoch").unwrap();
    let start = Arc::new(Barrier::new(8));
    let claims: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                store.acquire(&actor(&store), None)
            })
        })
        .collect();
    let results: Vec<_> = claims.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| **r == Ok((1, 0))).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|r| r.as_ref().is_err_and(|e| e == "writer held"))
            .count(),
        7
    );
    store.revoke(1).unwrap();
    assert_eq!(store.acquire(&actor(&store), None).unwrap(), (2, 0));
    store.revoke(1).unwrap();
    assert!(store.registration(1, stamp(1, false)).is_err());
    assert_eq!(row(&store, "run")["writer"]["generation"], 2);
    assert!(store.acquire(&actor(&store), None).is_err());
}

#[test]
fn registration_and_revocation_commit_as_one_lease_or_roll_back() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), "p", "a").unwrap();
    store.acquire(&actor(&store), None).unwrap();
    assert!(store.bind(1, "sid", stamp(1, true)).is_err());
    store.registration(1, stamp(1, false)).unwrap();
    store.bind(1, "sid", stamp(1, true)).unwrap();
    let before = row(&store, "run");
    assert_eq!(before["writer"]["registration"]["sid"], "sid");
    assert_eq!(before["writer"]["registration"]["serial"], before["serial"]);
    let aborted: Result<(), String> = store.update(|run, txn| {
        run.writer = None;
        txn.open_table(META)
            .unwrap()
            .insert("run", serde_json::to_vec(&run).unwrap().as_slice())
            .unwrap();
        txn.open_table(JOURNAL)
            .unwrap()
            .insert(1, &b"false"[..])
            .unwrap();
        Err("forced rollback".into())
    });
    assert!(aborted.is_err());
    assert_eq!(row(&store, "run"), before);
    assert!(
        store
            .client
            .database()
            .begin_read()
            .unwrap()
            .open_table(JOURNAL)
            .unwrap()
            .is_empty()
            .unwrap()
    );
    store.revoke(1).unwrap();
    assert!(row(&store, "run")["writer"].is_null());
    store.acquire(&actor(&store), None).unwrap();
    assert!(store.registration(2, stamp(1, false)).is_err());
    store.registration(2, stamp(2, false)).unwrap();
    store.registration(2, None).unwrap();
    assert!(row(&store, "run")["writer"]["registration"].is_null());
    assert_eq!(row(&store, "run")["serial"], 2);
}

#[test]
fn interrupted_run_retains_facts_not_authority_or_replay_across_epochs() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), "p", "a").unwrap();
    let id = store.client.id().to_owned();
    let controller = store.enroller.id32().to_owned();
    assert!(roger::is_id32(&id));
    store.append(&json!({"update":"old"})).unwrap();
    assert_eq!(store.acquire(&actor(&store), Some(1)).unwrap(), (1, 1));
    store.registration(1, stamp(1, false)).unwrap();
    store.bind(1, "sid", stamp(1, true)).unwrap();
    drop(store);
    assert!(Store::open(dir.path(), "other", "b").is_err());
    assert!(Store::open(dir.path(), "p", "a").is_err());
    let next = Store::open(dir.path(), "p", "b").unwrap();
    assert_eq!(next.client.id(), id);
    assert_ne!(next.enroller.id32(), controller);
    let previous = row(&next, "previous");
    assert_eq!(previous["epoch"], "a");
    assert_eq!(previous["head"], 1);
    assert_eq!(previous["revoked"]["cursor"], 1);
    assert_eq!(previous["revoked"]["registration"]["serial"], 1);
    assert_eq!(next.initial_serial, 1);
    assert!(next.snapshot(None).unwrap().is_empty());
    {
        let txn = next.client.database().begin_read().unwrap();
        let archive = txn.open_table(PREVIOUS).unwrap();
        let old: Value = serde_json::from_slice(archive.get(1).unwrap().unwrap().value()).unwrap();
        assert_eq!(old, json!({"update":"old"}));
    }
    assert!(next.acquire(&actor(&next), Some(1)).is_err());
    assert_eq!(next.acquire(&actor(&next), None).unwrap(), (1, 0));
    let record = json!({"reason":"signal","owner":{"epoch":"b"}});
    next.finish(&record).unwrap();
    assert!(row(&next, "run")["writer"].is_null());
    assert!(next.acquire(&actor(&next), None).is_err());
    drop(next);
    let last = Store::open(dir.path(), "p", "c").unwrap();
    assert_eq!(row(&last, "teardown"), record);
    assert_eq!(row(&last, "previous")["outcome"], "recorded");
}

#[test]
fn cursor_rows_are_independent_and_do_not_confer_writer_authority() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), "p", "a").unwrap();
    let a = actor(&store);
    let b = actor(&store);
    let reader = actor(&store);
    store.append(&json!("update")).unwrap();
    store.acquire(&a, None).unwrap();
    store.bind(1, "sid", None).unwrap();
    // Model a future observer in storage, without adding an admission route.
    store
        .update(|_, txn| {
            Participant::enroll(txn, &reader, 7, Role::Reader)?;
            txn.open_table(CURSORS)
                .unwrap()
                .insert(("sid", reader.id32(), 7), 1)
                .unwrap();
            Ok(())
        })
        .unwrap();
    assert!(store.registration(7, stamp(1, false)).is_err());
    let snapshot = store.client.database().begin_read().unwrap();
    store.revoke(1).unwrap();
    assert!(store.acquire(&a, None).is_err());
    store.acquire(&b, Some(1)).unwrap();
    store.bind(2, "sid", None).unwrap();
    assert!(
        store.terminate(&a).is_err(),
        "retired identity cannot terminate B"
    );
    let now = store.client.database().begin_read().unwrap();
    let before = snapshot.open_table(CURSORS).unwrap();
    let cursors = now.open_table(CURSORS).unwrap();
    assert_eq!(before.len().unwrap(), 2);
    assert_eq!(cursors.len().unwrap(), 3);
    for (id, generation, cut) in [(&a, 1, 0), (&b, 2, 1), (&reader, 7, 1)] {
        assert_eq!(
            cursors
                .get(("sid", id.id32(), generation))
                .unwrap()
                .unwrap()
                .value(),
            cut
        );
    }
    let clients = now.open_table(CLIENTS).unwrap();
    for (id, role) in [
        (&a, Role::Retired),
        (&b, Role::Controller),
        (&reader, Role::Reader),
    ] {
        let record: Participant =
            serde_json::from_slice(clients.get(id.id32()).unwrap().unwrap().value()).unwrap();
        assert_eq!(record.role, role);
    }
    assert_eq!(row(&store, "run")["writer"]["client"], b.id32());
}

#[test]
fn missing_or_replaced_client_key_does_not_reenroll() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), "p", "a").unwrap();
    let home = store.client.home_peer().to_owned();
    drop(store);
    let key = dir.path().join("client.key");
    std::fs::remove_file(&key).unwrap();
    assert!(Store::open(dir.path(), "p", "b").is_err());
    SecretIdentity::create_client(&home)
        .unwrap()
        .save_0600(&key)
        .unwrap();
    assert!(Store::open(dir.path(), "p", "b").is_err());
}

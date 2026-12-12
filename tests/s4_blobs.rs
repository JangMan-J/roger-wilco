//! Manifest-first retries, concurrent custody, settlement-time GC and restart fetch (§7).
mod common;
use common::Daemon;
use roger::Client;
use roger_crypto::{ed25519_strict::KeyPair, keychain::SecretIdentity, sig::sign_mail};
use roger_wire::{
    blob::{BlobFiles, Descriptor, digest},
    canon::Value,
    cdc::{CDC_MAX, MAX_BLOB_CHUNKS, blob_root_sha256},
    manifest::{ManifestEntry, encode_manifest},
    sha256::{hex_encode, sha256, sha256_hex},
    wire::encode_bulk_record,
};
use std::{sync::Arc, time::Duration};
use tokio::io::AsyncReadExt;
use wilco::{
    link::{FrameReader, frame_type, obj, write_frame},
    peer_db::PeerDb,
};

#[tokio::test]
async fn local_blob_survives_source_removal_and_settlement() {
    let dir = tempfile::tempdir().unwrap();
    let p = Daemon::spawn(&dir.path().join("p"));
    let path = dir.path().join("file");
    let sender = Client::create(&dir.path().join("s"), &p.socket())
        .await
        .unwrap();
    let recv = Client::create(&dir.path().join("r"), &p.socket())
        .await
        .unwrap();
    let text = "é".repeat(8193);
    let mail = sender
        .prepare_body(recv.id(), None, &[], &text)
        .await
        .unwrap();
    let sender_id = sender.id().to_string();
    drop(sender);
    let sender = Client::open(&dir.path().join("s"), &p.socket(), &sender_id)
        .await
        .unwrap();
    let outcomes = sender.submit_pending().await.unwrap();
    assert_eq!(mail, outcomes[0].0);
    outcomes[0].1.as_ref().unwrap();
    std::fs::write(&path, [255; 37]).unwrap();
    sender.send_file(recv.id(), None, &[], &path).await.unwrap();
    std::fs::remove_file(&path).unwrap();
    let page = recv.pull(0, 10).await.unwrap();
    assert_eq!(page.messages.len(), 2);
    for delivery in &page.messages {
        let d = Descriptor::parse(delivery.record.get("blob").unwrap()).unwrap();
        let root = hex_encode(&d.root);
        recv.store(delivery).unwrap();
        recv.ack(delivery.seq).await.unwrap();
        recv.export_blob(&root, &path).await.unwrap();
        let expected = if delivery.seq == 1 {
            text.as_bytes()
        } else {
            &[255; 37]
        };
        assert_eq!(std::fs::read(&path).unwrap(), expected);
        assert_eq!(recv.read_blob(&root, 2, 5).await.unwrap(), &expected[2..7]);
    }
}

struct Link {
    conn: quinn::Connection,
    send: quinn::SendStream,
    reader: FrameReader<quinn::RecvStream>,
}
impl Link {
    async fn dial(target: &Daemon, peer: &SecretIdentity, owner: &SecretIdentity) -> Self {
        let key = Arc::new(KeyPair::from_secret_bytes(
            *peer.active_keypair().as_secret_bytes(),
        ));
        let mut ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        ep.set_default_client_config(wilco::tls::client_config(&key).unwrap());
        let conn = ep
            .connect(target.addr, wilco::tls::TLS_SERVER_NAME)
            .unwrap()
            .await
            .unwrap();
        let (mut send, recv) = conn.open_bi().await.unwrap();
        let greeting = obj(vec![
            ("type", Value::str("wilco")),
            ("proto", Value::str("rpp")),
            ("role", Value::str("peer")),
            ("chain", peer.chain().to_value()),
            ("owner_chain", owner.chain().to_value()),
            ("key_seq", Value::Int(0)),
            ("id", Value::str(peer.id32())),
        ]);
        write_frame(&mut send, &greeting).await.unwrap();
        let mut reader = FrameReader::new(recv);
        assert_eq!(frame_type(&reader.next().await.unwrap().unwrap()), "roger");
        Self { conn, send, reader }
    }
    async fn request(&mut self, frame: &Value, expected: &str) -> Value {
        write_frame(&mut self.send, frame).await.unwrap();
        let v = self.reply(expected).await;
        assert_eq!(v.get("req"), frame.get("req"));
        v
    }
    async fn reply(&mut self, expected: &str) -> Value {
        loop {
            let v = tokio::time::timeout(Duration::from_secs(30), self.reader.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            // Skip unsolicited board pushes; production boards still flow.
            if frame_type(&v) == "deliver" {
                continue;
            }
            assert_eq!(frame_type(&v), expected, "{v:?}");
            return v;
        }
    }
    async fn stream(&self, need: &Value) -> quinn::SendStream {
        let mut stream = self.conn.open_uni().await.unwrap();
        stream
            .write_all(&digest(need, "transfer_id").unwrap())
            .await
            .unwrap();
        stream
    }
    async fn fetch(&mut self, frame: Value) -> quinn::RecvStream {
        let reply = self.request(&frame, "blob_ready").await;
        assert_eq!(
            reply.get("blob").unwrap().get("root_sha256"),
            frame.get("root_sha256")
        );
        let mut stream = self.conn.accept_uni().await.unwrap();
        let mut id = [0; 32];
        stream.read_exact(&mut id).await.unwrap();
        assert_eq!(id, digest(&reply, "transfer_id").unwrap());
        stream
    }
}
async fn finish(mut stream: quinn::SendStream) {
    stream.write_all(&[0; 4]).await.unwrap();
    stream.finish().unwrap()
}
async fn check_record(stream: &mut quinn::RecvStream, bytes: &[u8]) {
    let mut data = vec![0; 36 + bytes.len()];
    stream.read_exact(&mut data).await.unwrap();
    assert!(data == encode_bulk_record(bytes).unwrap());
}
fn signed(
    author: &SecretIdentity,
    to: &str,
    target: &str,
    req: i64,
    payload: (&str, Value),
) -> Value {
    let unsigned = obj(vec![
        ("type", Value::str("send")),
        ("kind", Value::str("direct")),
        ("to", Value::str(to)),
        ("authority", Value::str(target)),
        ("from", Value::str(author.id32())),
        ("req", Value::Int(req)),
        ("mail", Value::str(format!("m-{req}"))),
        ("hlc", Value::Int(1)),
        payload,
    ]);
    let Value::Obj(mut fields) = sign_mail(author, &unsigned).unwrap() else {
        unreachable!()
    };
    let Value::Obj(auth) = &mut fields.iter_mut().find(|(k, _)| k == "auth").unwrap().1 else {
        unreachable!()
    };
    auth.push(("chain".into(), author.chain().to_value()));
    Value::Obj(fields)
}
fn entry(i: usize) -> ManifestEntry {
    (1, sha256(&[i as u8]))
}

#[tokio::test]
async fn relayed_send_waits_for_the_signed_roster_without_blocking_other_mail() {
    let tmp = tempfile::tempdir().unwrap();
    let home = Daemon::spawn(&tmp.path().join("home"));
    let author = SecretIdentity::create_client(&home.id).unwrap();
    let mut sender = common::Ipc::connect(&home, &author).await;

    let owner = SecretIdentity::create_owner().unwrap();
    let relay = SecretIdentity::create_daemon(&owner).unwrap();
    let dir = Daemon::spawn(&tmp.path().join("destination")).kill();
    PeerDb::open(&dir.join("data/peer.redb"))
        .unwrap()
        .commit_admission(relay.chain(), owner.chain(), "127.0.0.1:9420", 1)
        .unwrap();
    let dest = Daemon::spawn(&dir);
    let recipient = Client::create(&tmp.path().join("recipient"), &dest.socket())
        .await
        .unwrap();
    let pass = common::Ipc::connect(&dest, &dest.owner())
        .await
        .open()
        .await;
    let mut link = Link::dial(&dest, &relay, &owner).await;
    let send = |who, req| {
        signed(
            who,
            recipient.id(),
            &dest.id,
            req,
            ("body", Value::str("hello")),
        )
    };

    // The relay knows the author, but the destination has not seen its home board yet.
    write_frame(&mut link.send, &send(&author, 1))
        .await
        .unwrap();
    let direct = SecretIdentity::create_client(relay.id32()).unwrap();
    link.request(&send(&direct, 2), "accepted").await;
    assert_eq!(recipient.pull(0, 2).await.unwrap().high_water, 1);

    // Pairing supplies the signed roster. The original send completes without a retry.
    assert_eq!(
        frame_type(&sender.join(&author, &home.id, &pass, 1).await),
        "joined"
    );
    let accepted = link.reply("accepted").await;
    assert_eq!(accepted.get("req"), Some(&Value::Int(1)));
    let page = recipient.pull(0, 3).await.unwrap();
    assert_eq!(page.messages.len(), 2);
    assert_eq!(page.messages[1].from, author.id32());
}

#[tokio::test(flavor = "multi_thread")]
async fn interrupted_page_nine_retries_only_edit_and_does_not_block_control() {
    const EDIT: usize = 700000;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("p");
    let client_dir = tmp.path().join("client");
    let owner = SecretIdentity::create_owner().unwrap();
    let peer = SecretIdentity::create_daemon(&owner).unwrap();
    let author = SecretIdentity::create_client(peer.id32()).unwrap();
    // Pre-seed the authenticated test peer, as permitted by §1.
    Daemon::spawn(&dir).kill();
    PeerDb::open(&dir.join("data/peer.redb"))
        .unwrap()
        .commit_admission(peer.chain(), owner.chain(), "127.0.0.1:9420", 1)
        .unwrap();
    let p = Daemon::spawn(&dir);
    let recipient = Client::create(&client_dir, &p.socket()).await.unwrap();
    let mut link = Link::dial(&p, &peer, &owner).await;
    let old: Vec<_> = (0..257).map(entry).collect();
    let old_desc = obj(vec![
        ("total_bytes", Value::Int(257)),
        (
            "root_sha256",
            Value::str(hex_encode(&blob_root_sha256(257, &old))),
        ),
        (
            "chunks",
            Value::Arr(
                old.iter()
                    .map(|(_, h)| {
                        obj(vec![
                            ("sha256", Value::str(hex_encode(h))),
                            ("len", Value::Int(1)),
                        ])
                    })
                    .collect(),
            ),
        ),
    ]);
    let send = |req, payload| signed(&author, recipient.id(), &p.id, req, payload);
    let need = link
        .request(&send(1, ("blob", old_desc)), "blob_need")
        .await;
    let mut stream = link.stream(&need).await;
    for i in 0..256 {
        stream
            .write_all(&encode_bulk_record(&[i as u8]).unwrap())
            .await
            .unwrap();
    }
    finish(stream).await;
    link.reply("accepted").await;
    let first = recipient.pull(0, 1).await.unwrap();
    recipient.store(&first.messages[0]).unwrap();

    let edit = b"edited";
    let mut entries = old[..256].repeat(MAX_BLOB_CHUNKS / 256);
    entries[EDIT] = (edit.len() as u32, sha256(edit));
    let raw = encode_manifest(&entries).unwrap();
    let total = (MAX_BLOB_CHUNKS + edit.len() - 1) as u64;
    let root = Value::str(hex_encode(&blob_root_sha256(total, &entries)));
    let desc = obj(vec![
        ("total_bytes", Value::Int(total as i64)),
        ("chunk_count", Value::Int(MAX_BLOB_CHUNKS as i64)),
        ("root_sha256", root.clone()),
        ("manifest_sha256", Value::str(sha256_hex(&raw))),
        ("manifest_bytes", Value::Int(raw.len() as i64)),
    ]);
    let upload = send(2, ("blob", desc));
    for attempt in 0..2 {
        let need = link.request(&upload, "blob_need").await;
        assert_eq!(need.get("want_manifest"), Some(&Value::Bool(true)));
        assert!(need.get("missing_ranges").is_none());
        let mut stream = link.stream(&need).await;
        for (i, page) in raw.chunks(CDC_MAX).enumerate() {
            let bytes = encode_bulk_record(page).unwrap();
            if attempt == 0 && i == 8 {
                stream.write_all(&bytes[..CDC_MAX / 2]).await.unwrap();
                link.conn.close(0u32.into(), b"interrupted");
                link = Link::dial(&p, &peer, &owner).await;
                break;
            }
            stream.write_all(&bytes).await.unwrap();
        }
        if attempt == 1 {
            finish(stream).await;
        }
    }
    let need = link.reply("blob_need").await;
    assert_eq!(need.get("want_manifest"), Some(&Value::Bool(false)));
    assert_eq!(
        need.get("missing_ranges"),
        Some(&Value::Arr(vec![Value::Arr(vec![
            Value::Int(EDIT as i64);
            2
        ])]))
    );
    // Reclaim the old version while its matching bytes are leased by the edited send.
    recipient.ack(1).await.unwrap();
    let files = BlobFiles(dir.join("data/blobs"));
    for &e in &old {
        files.read(e).unwrap();
    }
    let mut stream = link.stream(&need).await;
    let bytes = encode_bulk_record(edit).unwrap();
    stream.write_all(&bytes[..38]).await.unwrap();
    link.request(&send(3, ("body", Value::str("small"))), "accepted")
        .await;
    assert_eq!(recipient.pull(1, 5).await.unwrap().high_water, 2);
    stream.write_all(&bytes[38..]).await.unwrap();
    finish(stream).await;
    assert_eq!(
        link.reply("accepted").await.get("req"),
        Some(&Value::Int(2))
    );
    drop(link);
    drop(recipient);
    p.kill();
    let p = Daemon::spawn(&dir);
    let mut link = Link::dial(&p, &peer, &owner).await;
    let fetch = |req, opt| {
        obj(vec![
            ("type", Value::str("blob_fetch")),
            ("root_sha256", root.clone()),
            ("req", Value::Int(req)),
            opt,
        ])
    };
    let mut stream = link
        .fetch(fetch(4, ("manifest_only", Value::Bool(true))))
        .await;
    for page in raw.chunks(CDC_MAX) {
        check_record(&mut stream, page).await;
    }
    assert_eq!(stream.read_u32().await.unwrap(), 0);
    let mut stream = link
        .fetch(fetch(
            5,
            (
                "ranges",
                Value::Arr(vec![Value::Arr(vec![
                    Value::Int(EDIT as i64 - 1),
                    Value::Int(EDIT as i64 + 1),
                ])]),
            ),
        ))
        .await;
    for data in [&[(EDIT - 1) as u8][..], edit, &[(EDIT + 1) as u8]] {
        check_record(&mut stream, data).await;
    }
    assert_eq!(stream.read_u32().await.unwrap(), 0);
}

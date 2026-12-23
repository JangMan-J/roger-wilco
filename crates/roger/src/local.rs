//! Local-only Roger enrollment. The embedded registry has its own home
//! chain, not the user's Wilco daemon, mail privileges or network routes.
use crate::client_db::{CLIENT_META, ClientDb, META_CHAIN};
use crate::{Value, b64_encode, fill_os_random, obj};
use redb::{Database, ReadableTable};
use roger_crypto::ed25519_strict::b64_decode_fixed;
use roger_crypto::keychain::{KeyChain, SecretIdentity};
use roger_crypto::sig::local_auth_signing_input;
use roger_wire::wire::{IPC_VERSION, RPP_PROTOCOL};
use std::{io, path::Path};

/// Client-role wilco, shared with peer.sock (including OwnerAuthority).
pub fn proof(who: &SecretIdentity, peer: &str, nonce: &str) -> io::Result<Value> {
    let seq = who.active_key_seq();
    let input = local_auth_signing_input(who.id32(), peer, seq, nonce)?;
    Ok(obj(vec![
        ("auth_sig", Value::str(b64_encode(&who.sign(&input)))),
        ("chain", who.chain().to_value()),
        ("id", Value::str(who.id32())),
        ("ipc_version", Value::Int(IPC_VERSION)),
        ("key_seq", Value::Int(seq as i64)),
        ("proto", Value::str(RPP_PROTOCOL)),
        ("role", Value::str("client")),
        ("type", Value::str("wilco")),
    ]))
}

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "local client identity mismatch",
    )
}

/// Like peer.sock, but only a pre-enrolled client at its pinned key may answer.
pub fn verify(pin: &KeyChain, peer: &str, nonce: &str, frame: &Value) -> io::Result<()> {
    let string = |k| frame.get(k).and_then(Value::as_str);
    let seq = pin.active_key_seq();
    if pin.home_peer() != Some(peer)
        || string("type") != Some("wilco")
        || string("proto") != Some(RPP_PROTOCOL)
        || string("role") != Some("client")
        || string("id") != Some(pin.id32())
        || frame.get("ipc_version").and_then(Value::as_i64) != Some(IPC_VERSION)
        || frame.get("key_seq").and_then(Value::as_u64) != Some(seq)
        || KeyChain::from_value(frame.get("chain").ok_or_else(denied)?)?.to_canon_bytes()?
            != pin.to_canon_bytes()?
    {
        return Err(denied());
    }
    let sig = b64_decode_fixed::<64>(string("auth_sig").ok_or_else(denied)?)?;
    pin.verify_sig_at(
        seq,
        &local_auth_signing_input(pin.id32(), peer, seq, nonce)?,
        &sig,
    )
}

/// An application-local Roger client. Holds the exclusive ClientDb open for
/// the lifetime of the local service. Does not implement network operations.
pub struct LocalClient {
    identity: SecretIdentity,
    db: ClientDb,
}

impl LocalClient {
    /// Register once in a private directory, or prove possession of the
    /// existing registered key. A missing or changed key cannot replace a pin.
    pub fn register(dir: &Path) -> io::Result<Self> {
        let db = ClientDb::open_local(&dir.join("client.redb"))?;
        let key = dir.join("client.key");
        let txn = db.db.begin_write().map_err(io::Error::other)?;
        let identity = {
            let mut meta = txn.open_table(CLIENT_META).map_err(io::Error::other)?;
            let read = |k: &'static str| -> io::Result<Option<KeyChain>> {
                meta.get(k)
                    .map_err(io::Error::other)?
                    .map(|v| KeyChain::from_canon_bytes(v.value()))
                    .transpose()
            };
            let (owner, home, pin, identity) =
                match (read("local_owner")?, read("local_home")?, read(META_CHAIN)?) {
                    (None, None, None) => {
                        // These inception chains name an isolated registry. It
                        // needs no daemon or owner signing key after inception.
                        let root = SecretIdentity::create_owner()?;
                        let home = SecretIdentity::create_daemon(&root)?;
                        let client = SecretIdentity::create_client(home.id32())?;
                        client.save_0600(&key)?;
                        (
                            root.chain().clone(),
                            home.chain().clone(),
                            client.chain().clone(),
                            client,
                        )
                    }
                    (Some(root), Some(home), Some(pin)) => {
                        (root, home, pin, SecretIdentity::load(&key)?)
                    }
                    _ => return Err(denied()),
                };
            home.verify_daemon_owner(&owner)?;
            let mut bytes = [0; 32];
            fill_os_random(&mut bytes)?;
            let nonce = b64_encode(&bytes);
            verify(
                &pin,
                home.id32(),
                &nonce,
                &proof(&identity, home.id32(), &nonce)?,
            )?;
            for (name, chain) in [
                ("local_owner", owner),
                ("local_home", home),
                (META_CHAIN, pin),
            ] {
                meta.insert(name, chain.to_canon_bytes()?.as_slice())
                    .map_err(io::Error::other)?;
            }
            identity
        };
        txn.commit().map_err(io::Error::other)?;
        Ok(Self { identity, db })
    }

    pub fn id(&self) -> &str {
        self.identity.id32()
    }
    pub fn home_peer(&self) -> &str {
        self.identity.chain().home_peer().expect("verified home")
    }
    pub fn chain(&self) -> &KeyChain {
        self.identity.chain()
    }
    pub fn proof(&self, nonce: &str) -> io::Result<Value> {
        proof(&self.identity, self.home_peer(), nonce)
    }

    /// Sign an application record, distinct from any protocol message.
    pub fn sign_record(&self, record: &[u8]) -> String {
        let mut input = b"roger.local.record.v1\0".to_vec();
        input.extend_from_slice(record);
        b64_encode(&self.identity.sign(&input))
    }

    /// Application tables share the enrolled client's lifetime and redb
    /// write serialization. Use an application-specific table prefix.
    pub fn database(&self) -> &Database {
        &self.db.db
    }
}

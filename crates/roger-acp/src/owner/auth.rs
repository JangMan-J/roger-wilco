//! Private local control handshake. A fresh client signs in its own right;
//! the epoch enrollment key separately admits that ID to this binding.
//! Neither proof authorizes an ACP action without the owner lease.
use super::{CONTROL, Reader, SocketWriter, Store, Stream, local, random_id, write_frame};
use roger_crypto::keychain::{KeyChain, SecretIdentity};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};
use tokio::io::{AsyncBufRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::time::{Duration, timeout};

#[cfg(test)]
mod tests;
fn challenge(control: &Value, salt: &str) -> Result<String, String> {
    let transcript = json!(["roger-acp-owner/1", salt, control]);
    let value = roger::parse_json_value(&transcript.to_string()).map_err(|e| e.to_string())?;
    let bytes = roger::canon_bytes(&value).map_err(|e| e.to_string())?;
    Ok(roger::b64_encode(&roger::sha256(&bytes)))
}

fn encode(frame: roger::Value) -> Result<Value, String> {
    let bytes = roger::canon_bytes(&frame).map_err(|e| e.to_string())?;
    serde_json::from_slice(&bytes).map_err(|e| e.to_string())
}

fn verify(pin: &KeyChain, peer: &str, nonce: &str, proof: &Value) -> Result<(), String> {
    let proof = roger::parse_json_value(&proof.to_string()).map_err(|e| e.to_string())?;
    roger::local::verify(pin, peer, nonce, &proof).map_err(|e| e.to_string())
}

pub(super) struct Authenticated {
    pub reader: Reader,
    pub writer: SocketWriter,
    pub control: Value,
    pub client: KeyChain,
}

pub(super) async fn handshake(
    stream: Stream,
    store: Arc<Store>,
    token: String,
) -> Option<Authenticated> {
    let (read, mut writer) = local::admit(stream)?;
    let mut reader = Reader {
        id: 0,
        socket: BufReader::new(read),
        buf: Vec::new(),
    };
    timeout(Duration::from_secs(5), async {
        let control = reader.receive().await.ok()??;
        let reason = if control["token"] != token {
            Some("bad token")
        } else if control["epoch"] != store.epoch {
            Some("owner epoch mismatch")
        } else if control["profile"] != store.profile {
            Some("owner profile mismatch")
        } else if !matches!(control[CONTROL].as_str(), Some("attach" | "terminate"))
            || control["nonce"].as_str().is_none_or(|n| n.len() != 64)
        {
            Some("expected signed control")
        } else {
            None
        };
        if let Some(reason) = reason {
            write_frame(&mut writer, &json!({CONTROL:"rejected","reason":reason})).await;
            return None;
        }
        let salt = random_id().ok()?;
        let nonce = challenge(&control, &salt).ok()?;
        let proof = encode(store.client.proof(&nonce).ok()?).ok()?;
        if !write_frame(
            &mut writer,
            &json!({"type":"roger","salt":salt,"proof":proof}),
        )
        .await
        {
            return None;
        }
        let answer = reader.receive().await.ok()??;
        let home = store.client.home_peer();
        verify(&store.enroller, home, &nonce, &answer["enrollment"]).ok()?;
        let chain = roger::parse_json_value(&answer["client"]["chain"].to_string()).ok()?;
        let client = KeyChain::from_value(&chain).ok()?;
        if control["client"] != client.id32()
            || client.id32() == store.enroller.id32()
            || client.id32() == store.client.id()
        {
            return None;
        }
        verify(&client, home, &nonce, &answer["client"]).ok()?;
        Some(Authenticated {
            client,
            reader,
            writer,
            control,
        })
    })
    .await
    .ok()?
}

async fn receive(read: &mut (impl AsyncBufRead + Unpin)) -> Result<Value, String> {
    let mut buf = Vec::new();
    if !super::line(read, &mut buf)
        .await
        .map_err(|e| e.to_string())?
    {
        return Err("owner authentication closed".into());
    }
    serde_json::from_slice(&buf).map_err(|e| e.to_string())
}

pub(super) async fn request(
    dir: &Path,
    identity: &Value,
    mut control: Value,
    read: &mut (impl AsyncBufRead + Unpin),
    write: &mut (impl AsyncWrite + Unpin),
) -> Result<Value, String> {
    let _private = local::private_dir(dir).map_err(|e| e.to_string())?;
    let enroller = SecretIdentity::load(&dir.join("enroller.key")).map_err(|e| e.to_string())?;
    let peer = enroller.chain().home_peer().ok_or("unhomed enroller")?;
    let chain = std::fs::read(dir.join("client.pub")).map_err(|e| e.to_string())?;
    let owner = KeyChain::from_canon_bytes(&chain).map_err(|e| e.to_string())?;
    if identity["client"] != owner.id32()
        || identity["enroller"] != enroller.id32()
        || identity["peer"] != peer
    {
        return Err("owner ID32 mismatch".into());
    }
    let client = SecretIdentity::create_client(peer).map_err(|e| e.to_string())?;
    control["client"] = json!(client.id32());
    control["nonce"] = json!(random_id()?);
    write
        .write_all(format!("{control}\n").as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    let greeting = receive(read).await?;
    if greeting["type"] != "roger" {
        return Err("missing signed Roger challenge".into());
    }
    let nonce = challenge(&control, greeting["salt"].as_str().ok_or("missing salt")?)?;
    verify(&owner, peer, &nonce, &greeting["proof"])?;
    let sign = |who| encode(roger::local::proof(who, peer, &nonce).map_err(|e| e.to_string())?);
    let answer = json!({"enrollment":sign(&enroller)?,"client":sign(&client)?});
    write
        .write_all(format!("{answer}\n").as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    let reply = receive(read).await?;
    if reply[CONTROL] == "attached" && reply["client"] != client.id32() {
        return Err("attachment client mismatch".into());
    }
    Ok(reply)
}

//! Principals, `KeyChain` verification, immutable `home_peer` and daemon `owner`
//! inception records, key rotation (`1..=64`), pin comparison, and `0600` `.key`
//! persistence (`protocol.md` §2, `implementation.md` §§1, 5).

use crate::ed25519_strict::{
    KeyPair, b64_decode_fixed, b64_encode, validate_public_key_strict, verify_strict,
};
use crate::sig::peer_owner_signing_input;
use roger_wire::canon::{Value, canon_bytes, parse_json_value};
use roger_wire::sha256::{hex_decode_fixed, hex_encode, sha256};
use roger_wire::wire::{MAX_KEY_ROTATIONS, atomic_write_file, check_id32, is_id32};
use std::io;
use std::path::Path;
use zeroize::Zeroize;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Inception {
    /// Client (`home_peer: Some(peer_id32)`) or unhomed owner (`home_peer: None`).
    Principal {
        home_peer: Option<String>,
        pk_0: [u8; 32],
        next_pk_hash_0: [u8; 32],
    },
    /// Peer daemon (`{next_pk_hash_0, owner, owner_key_seq, owner_sig, pk_0}`).
    Daemon {
        pk_0: [u8; 32],
        next_pk_hash_0: [u8; 32],
        owner: String,
        owner_key_seq: u64,
        owner_sig: [u8; 64],
    },
}

impl Inception {
    pub fn pk_0(&self) -> [u8; 32] {
        match self {
            Self::Principal { pk_0, .. } | Self::Daemon { pk_0, .. } => *pk_0,
        }
    }

    pub fn next_pk_hash_0(&self) -> [u8; 32] {
        match self {
            Self::Principal { next_pk_hash_0, .. } | Self::Daemon { next_pk_hash_0, .. } => {
                *next_pk_hash_0
            }
        }
    }

    pub fn home_peer(&self) -> Option<&str> {
        match self {
            Self::Principal { home_peer, .. } => home_peer.as_deref(),
            Self::Daemon { .. } => None,
        }
    }

    pub fn is_daemon(&self) -> bool {
        matches!(self, Self::Daemon { .. })
    }

    pub fn to_value(&self) -> Value {
        match self {
            Self::Principal {
                home_peer,
                pk_0,
                next_pk_hash_0,
            } => Value::obj(vec![
                (
                    "home_peer".into(),
                    match home_peer {
                        Some(p) => Value::str(p.clone()),
                        None => Value::Null,
                    },
                ),
                (
                    "next_pk_hash_0".into(),
                    Value::str(hex_encode(next_pk_hash_0)),
                ),
                ("pk_0".into(), Value::str(b64_encode(pk_0))),
            ]),
            Self::Daemon {
                pk_0,
                next_pk_hash_0,
                owner,
                owner_key_seq,
                owner_sig,
            } => Value::obj(vec![
                (
                    "next_pk_hash_0".into(),
                    Value::str(hex_encode(next_pk_hash_0)),
                ),
                ("owner".into(), Value::str(owner.clone())),
                ("owner_key_seq".into(), Value::Int(*owner_key_seq as i64)),
                ("owner_sig".into(), Value::str(b64_encode(owner_sig))),
                ("pk_0".into(), Value::str(b64_encode(pk_0))),
            ]),
        }
    }

    pub fn from_value(val: &Value) -> io::Result<Self> {
        let Some(pairs) = val.as_obj() else {
            return Err(invalid_chain("inception must be a JSON object"));
        };
        match pairs.len() {
            3 => {
                let home_val = req_field(val, "home_peer")?;
                let home_peer = if home_val.is_null() {
                    None
                } else {
                    let s = home_val.as_str().ok_or_else(|| {
                        invalid_chain("inception.home_peer must be string or null")
                    })?;
                    check_id32(s, "inception.home_peer")?;
                    Some(s.to_string())
                };
                let pk_0 = b64_decode_fixed::<32>(req_str(val, "pk_0")?)?;
                validate_public_key_strict(&pk_0)?;
                let next_pk_hash_0 = hex_decode_fixed::<32>(req_str(val, "next_pk_hash_0")?)?;
                Ok(Self::Principal {
                    home_peer,
                    pk_0,
                    next_pk_hash_0,
                })
            }
            5 => {
                let pk_0 = b64_decode_fixed::<32>(req_str(val, "pk_0")?)?;
                validate_public_key_strict(&pk_0)?;
                let next_pk_hash_0 = hex_decode_fixed::<32>(req_str(val, "next_pk_hash_0")?)?;
                let owner = req_str(val, "owner")?.to_string();
                check_id32(&owner, "inception.owner")?;
                let owner_key_seq = req_u64(val, "owner_key_seq")?;
                if owner_key_seq > MAX_KEY_ROTATIONS {
                    return Err(invalid_chain("inception.owner_key_seq exceeds 64"));
                }
                let owner_sig = b64_decode_fixed::<64>(req_str(val, "owner_sig")?)?;
                Ok(Self::Daemon {
                    pk_0,
                    next_pk_hash_0,
                    owner,
                    owner_key_seq,
                    owner_sig,
                })
            }
            _ => Err(invalid_chain(
                "inception must have exact principal (3) or daemon (5) fields",
            )),
        }
    }

    pub fn derive_id32(&self) -> io::Result<String> {
        let canon = canon_bytes(&self.to_value())?;
        let mut preimage = Vec::with_capacity(9 + canon.len());
        preimage.extend_from_slice(b"roger-id\n");
        preimage.extend_from_slice(&canon);
        Ok(hex_encode(&sha256(&preimage)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rotation {
    pub key_seq: u64,
    pub new_pk: [u8; 32],
    pub next_pk_hash: [u8; 32],
    pub home_peer: Option<String>,
    pub hlc: i64,
    pub sig: [u8; 64],
}

impl Rotation {
    pub fn unsigned_value(
        key_seq: u64,
        new_pk: &[u8; 32],
        next_pk_hash: &[u8; 32],
        home_peer: Option<&str>,
        hlc: i64,
    ) -> Value {
        Value::obj(vec![
            ("hlc".into(), Value::Int(hlc)),
            (
                "home_peer".into(),
                match home_peer {
                    Some(p) => Value::str(p),
                    None => Value::Null,
                },
            ),
            ("key_seq".into(), Value::Int(key_seq as i64)),
            ("new_pk".into(), Value::str(b64_encode(new_pk))),
            ("next_pk_hash".into(), Value::str(hex_encode(next_pk_hash))),
        ])
    }

    pub fn to_value(&self) -> Value {
        let Value::Obj(mut pairs) = Self::unsigned_value(
            self.key_seq,
            &self.new_pk,
            &self.next_pk_hash,
            self.home_peer.as_deref(),
            self.hlc,
        ) else {
            unreachable!()
        };
        pairs.push(("sig".into(), Value::str(b64_encode(&self.sig))));
        Value::Obj(pairs)
    }

    fn from_value_checked(
        val: &Value,
        expected_seq: u64,
        prev_next_pk_hash: &[u8; 32],
        expected_home_peer: Option<&str>,
    ) -> io::Result<Self> {
        let Some(pairs) = val.as_obj() else {
            return Err(invalid_chain("rotation must be a JSON object"));
        };
        if pairs.len() != 6 {
            return Err(invalid_chain("rotation must have exact 6 fields"));
        }
        let key_seq = req_u64(val, "key_seq")?;
        if key_seq != expected_seq || key_seq == 0 || key_seq > MAX_KEY_ROTATIONS {
            return Err(invalid_chain(format!(
                "expected rotation key_seq {expected_seq}, got {key_seq}"
            )));
        }
        let new_pk = b64_decode_fixed::<32>(req_str(val, "new_pk")?)?;
        validate_public_key_strict(&new_pk)?;
        if sha256(&new_pk) != *prev_next_pk_hash {
            return Err(invalid_chain(
                "rotation new_pk does not match next_pk_hash commitment",
            ));
        }
        let next_pk_hash = hex_decode_fixed::<32>(req_str(val, "next_pk_hash")?)?;
        let home_val = req_field(val, "home_peer")?;
        let home_peer = if home_val.is_null() {
            None
        } else {
            let s = home_val
                .as_str()
                .ok_or_else(|| invalid_chain("rotation.home_peer must be string or null"))?;
            check_id32(s, "rotation.home_peer")?;
            Some(s.to_string())
        };
        if home_peer.as_deref() != expected_home_peer {
            return Err(invalid_chain(
                "rotation cannot mutate immutable inception home_peer",
            ));
        }
        let hlc = req_field(val, "hlc")?
            .as_i64()
            .ok_or_else(|| invalid_chain("rotation.hlc must be nonnegative integer"))?;
        let sig = b64_decode_fixed::<64>(req_str(val, "sig")?)?;

        let signed_bytes = canon_bytes(&Self::unsigned_value(
            key_seq,
            &new_pk,
            &next_pk_hash,
            home_peer.as_deref(),
            hlc,
        ))?;
        verify_strict(&new_pk, &signed_bytes, &sig)?;

        Ok(Self {
            key_seq,
            new_pk,
            next_pk_hash,
            home_peer,
            hlc,
            sig,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyChain {
    id32: String,
    inception: Inception,
    rotations: Vec<Rotation>,
}

impl KeyChain {
    pub fn new_verified(inception: Inception, rotations: Vec<Rotation>) -> io::Result<Self> {
        let tmp = Self {
            id32: inception.derive_id32()?,
            inception,
            rotations,
        };
        Self::from_value(&tmp.to_value())
    }

    pub fn id32(&self) -> &str {
        &self.id32
    }

    pub fn inception(&self) -> &Inception {
        &self.inception
    }

    pub fn rotations(&self) -> &[Rotation] {
        &self.rotations
    }

    pub fn is_daemon(&self) -> bool {
        self.inception.is_daemon()
    }

    pub fn is_unhomed_owner(&self) -> bool {
        !self.is_daemon() && self.home_peer().is_none()
    }

    pub fn home_peer(&self) -> Option<&str> {
        self.inception.home_peer()
    }

    pub fn owner_id32(&self) -> Option<&str> {
        match &self.inception {
            Inception::Daemon { owner, .. } => Some(owner.as_str()),
            Inception::Principal { .. } => None,
        }
    }

    pub fn active_key_seq(&self) -> u64 {
        self.rotations.len() as u64
    }

    pub fn active_public_key(&self) -> [u8; 32] {
        self.rotations
            .last()
            .map_or_else(|| self.inception.pk_0(), |r| r.new_pk)
    }

    pub fn active_next_pk_hash(&self) -> [u8; 32] {
        self.rotations
            .last()
            .map_or_else(|| self.inception.next_pk_hash_0(), |r| r.next_pk_hash)
    }

    pub fn public_key_at(&self, key_seq: u64) -> io::Result<[u8; 32]> {
        if key_seq == 0 {
            return Ok(self.inception.pk_0());
        }
        let idx =
            usize::try_from(key_seq - 1).map_err(|_| invalid_chain("key_seq out of range"))?;
        self.rotations
            .get(idx)
            .map(|r| r.new_pk)
            .ok_or_else(|| invalid_chain(format!("key_seq {key_seq} not present in KeyChain")))
    }

    pub fn verify_sig_at(&self, key_seq: u64, msg: &[u8], sig: &[u8; 64]) -> io::Result<()> {
        let pk = self.public_key_at(key_seq)?;
        verify_strict(&pk, msg, sig)
    }

    /// Verify that `self` is a daemon `KeyChain` whose `inception.owner_sig` was signed
    /// by the unhomed `owner_chain` (`protocol.md` §2.1).
    pub fn verify_daemon_owner(&self, owner_chain: &KeyChain) -> io::Result<()> {
        let Inception::Daemon {
            pk_0,
            next_pk_hash_0,
            owner,
            owner_key_seq,
            owner_sig,
        } = &self.inception
        else {
            return Err(invalid_chain("expected peer daemon KeyChain"));
        };
        if !owner_chain.is_unhomed_owner() {
            return Err(invalid_chain(
                "daemon owner must be an unhomed owner KeyChain",
            ));
        }
        if owner_chain.id32() != owner {
            return Err(invalid_chain(
                "owner_chain id32 does not match daemon inception.owner",
            ));
        }
        let preimage = peer_owner_signing_input(pk_0, next_pk_hash_0, owner, *owner_key_seq)?;
        owner_chain.verify_sig_at(*owner_key_seq, &preimage, owner_sig)
    }

    /// Compare `self` against an existing `pinned` history (`protocol.md` §2):
    /// rejects forks; when `require_live_extension` is true, rejects sequence rollbacks;
    /// returns the merged monotonic pin without ever lowering it.
    pub fn verify_against_pin(
        &self,
        pinned: &KeyChain,
        require_live_extension: bool,
    ) -> io::Result<KeyChain> {
        if self.id32 != pinned.id32 || self.inception != pinned.inception {
            return Err(invalid_chain("KeyChain inception mismatch against pin"));
        }
        let shared = self.rotations.len().min(pinned.rotations.len());
        if self.rotations[..shared] != pinned.rotations[..shared] {
            return Err(invalid_chain("KeyChain rotation fork detected against pin"));
        }
        if require_live_extension && self.rotations.len() < pinned.rotations.len() {
            return Err(invalid_chain(
                "KeyChain sequence rollback rejected for live authentication",
            ));
        }
        if self.rotations.len() >= pinned.rotations.len() {
            Ok(self.clone())
        } else {
            Ok(pinned.clone())
        }
    }

    pub fn to_value(&self) -> Value {
        Value::obj(vec![
            ("inception".into(), self.inception.to_value()),
            (
                "rotations".into(),
                Value::Arr(self.rotations.iter().map(Rotation::to_value).collect()),
            ),
        ])
    }

    pub fn from_value(val: &Value) -> io::Result<Self> {
        let Some(pairs) = val.as_obj() else {
            return Err(invalid_chain("KeyChain must be a JSON object"));
        };
        if pairs.len() != 2 {
            return Err(invalid_chain(
                "KeyChain must contain exact inception and rotations fields",
            ));
        }
        let inception = Inception::from_value(req_field(val, "inception")?)?;
        let rot_arr = req_field(val, "rotations")?
            .as_arr()
            .ok_or_else(|| invalid_chain("KeyChain.rotations must be an array"))?;
        if rot_arr.len() as u64 > MAX_KEY_ROTATIONS {
            return Err(invalid_chain("KeyChain exceeds 64 rotations"));
        }
        let expected_home = inception.home_peer();
        let mut prev_hash = inception.next_pk_hash_0();
        let mut rotations = Vec::with_capacity(rot_arr.len());
        for (idx, item) in rot_arr.iter().enumerate() {
            let rot =
                Rotation::from_value_checked(item, (idx + 1) as u64, &prev_hash, expected_home)?;
            prev_hash = rot.next_pk_hash;
            rotations.push(rot);
        }
        let id32 = inception.derive_id32()?;
        Ok(Self {
            id32,
            inception,
            rotations,
        })
    }

    pub fn to_canon_bytes(&self) -> io::Result<Vec<u8>> {
        canon_bytes(&self.to_value())
    }

    pub fn from_canon_bytes(bytes: &[u8]) -> io::Result<Self> {
        let text = std::str::from_utf8(bytes)
            .map_err(|e| invalid_chain(format!("invalid UTF-8 KeyChain: {e}")))?;
        Self::from_value(&parse_json_value(text)?)
    }
}

/// One-hash client home verification from `<P>.peer` board entries (`protocol.md` §§3–4):
/// `address == hex(H("roger-id\n" || C({home_peer: P, next_pk_hash_0, pk_0})))`.
pub fn verify_client_home_one_hash(
    address: &str,
    home_peer: &str,
    pk_0_b64: &str,
    next_pk_hash_0: &str,
) -> bool {
    if !is_id32(address) || !is_id32(home_peer) {
        return false;
    }
    let Ok(pk_0) = b64_decode_fixed::<32>(pk_0_b64) else {
        return false;
    };
    if validate_public_key_strict(&pk_0).is_err() {
        return false;
    }
    let Ok(next_pk_hash_0) = hex_decode_fixed::<32>(next_pk_hash_0) else {
        return false;
    };
    let inception = Inception::Principal {
        home_peer: Some(home_peer.to_string()),
        pk_0,
        next_pk_hash_0,
    };
    inception
        .derive_id32()
        .is_ok_and(|derived| derived == address)
}

/// Local signing identity holding the active secret key, pre-committed next secret key,
/// and verified public `KeyChain` (`implementation.md` §1).
#[derive(Clone)]
pub struct SecretIdentity {
    active_kp: KeyPair,
    next_kp: KeyPair,
    chain: KeyChain,
}

impl SecretIdentity {
    pub fn create_owner() -> io::Result<Self> {
        Self::create_principal(None)
    }

    pub fn create_client(home_peer: &str) -> io::Result<Self> {
        check_id32(home_peer, "client home_peer")?;
        Self::create_principal(Some(home_peer.to_string()))
    }

    fn create_principal(home_peer: Option<String>) -> io::Result<Self> {
        let active_kp = KeyPair::generate()?;
        let next_kp = KeyPair::generate()?;
        let inception = Inception::Principal {
            home_peer,
            pk_0: active_kp.public_bytes(),
            next_pk_hash_0: sha256(&next_kp.public_bytes()),
        };
        let chain = KeyChain::new_verified(inception, Vec::new())?;
        Ok(Self {
            active_kp,
            next_kp,
            chain,
        })
    }

    pub fn create_daemon(owner: &SecretIdentity) -> io::Result<Self> {
        if !owner.chain.is_unhomed_owner() {
            return Err(invalid_chain(
                "daemon inception requires an unhomed owner SecretIdentity",
            ));
        }
        let active_kp = KeyPair::generate()?;
        let next_kp = KeyPair::generate()?;
        let pk_0 = active_kp.public_bytes();
        let next_pk_hash_0 = sha256(&next_kp.public_bytes());
        let owner_id = owner.id32().to_string();
        let owner_key_seq = owner.active_key_seq();
        let preimage = peer_owner_signing_input(&pk_0, &next_pk_hash_0, &owner_id, owner_key_seq)?;
        let owner_sig = owner.sign(&preimage);
        let inception = Inception::Daemon {
            pk_0,
            next_pk_hash_0,
            owner: owner_id,
            owner_key_seq,
            owner_sig,
        };
        let chain = KeyChain::new_verified(inception, Vec::new())?;
        chain.verify_daemon_owner(owner.chain())?;
        Ok(Self {
            active_kp,
            next_kp,
            chain,
        })
    }

    pub fn id32(&self) -> &str {
        self.chain.id32()
    }

    pub fn chain(&self) -> &KeyChain {
        &self.chain
    }

    pub fn active_key_seq(&self) -> u64 {
        self.chain.active_key_seq()
    }

    pub fn active_keypair(&self) -> &KeyPair {
        &self.active_kp
    }

    pub fn sign(&self, msg: &[u8]) -> [u8; 64] {
        self.active_kp.sign(msg)
    }

    /// Rotate `key_seq -> key_seq + 1` (`<= 64`), promoting `next_kp` to `active_kp`,
    /// zeroizing the retired `active_kp` via `Drop`, and generating a fresh `next_kp`.
    pub fn rotate(&mut self, hlc: i64) -> io::Result<u64> {
        if hlc < 0 {
            return Err(invalid_chain("rotation hlc must be nonnegative"));
        }
        let next_seq = self.active_key_seq() + 1;
        if next_seq > MAX_KEY_ROTATIONS {
            return Err(invalid_chain(
                "sequence 64 is terminal; cannot rotate further",
            ));
        }
        let fresh_next_kp = KeyPair::generate()?;
        let new_pk = self.next_kp.public_bytes();
        let next_pk_hash = sha256(&fresh_next_kp.public_bytes());
        let home_peer = self.chain.home_peer().map(str::to_string);
        let unsigned =
            Rotation::unsigned_value(next_seq, &new_pk, &next_pk_hash, home_peer.as_deref(), hlc);
        let sig = self.next_kp.sign(&canon_bytes(&unsigned)?);
        let mut updated_rotations = self.chain.rotations.clone();
        updated_rotations.push(Rotation {
            key_seq: next_seq,
            new_pk,
            next_pk_hash,
            home_peer,
            hlc,
            sig,
        });
        let updated_chain =
            KeyChain::new_verified(self.chain.inception.clone(), updated_rotations)?;

        let promoted = std::mem::replace(&mut self.next_kp, fresh_next_kp);
        self.active_kp = promoted; // drops & zeroizes retired active_kp
        self.chain = updated_chain;
        Ok(next_seq)
    }

    pub fn save_0600(&self, path: &Path) -> io::Result<()> {
        let val = Value::obj(vec![
            (
                "active_sk".into(),
                Value::str(b64_encode(self.active_kp.as_secret_bytes())),
            ),
            ("chain".into(), self.chain.to_value()),
            (
                "next_sk".into(),
                Value::str(b64_encode(self.next_kp.as_secret_bytes())),
            ),
        ]);
        let mut bytes = canon_bytes(&val)?;
        let res = atomic_write_file(path, &bytes, true);
        bytes.zeroize();
        res
    }

    pub fn load(path: &Path) -> io::Result<Self> {
        let mut raw = std::fs::read(path)?;
        let parse_res = (|| -> io::Result<Self> {
            let text = std::str::from_utf8(&raw)
                .map_err(|e| invalid_chain(format!("invalid UTF-8 key file: {e}")))?;
            let val = parse_json_value(text)?;
            let mut active_sk = b64_decode_fixed::<32>(req_str(&val, "active_sk")?)?;
            let mut next_sk = b64_decode_fixed::<32>(req_str(&val, "next_sk")?)?;
            let active_kp = KeyPair::from_secret_bytes(active_sk);
            let next_kp = KeyPair::from_secret_bytes(next_sk);
            active_sk.zeroize();
            next_sk.zeroize();

            let chain = KeyChain::from_value(req_field(&val, "chain")?)?;
            if active_kp.public_bytes() != chain.active_public_key() {
                return Err(invalid_chain(
                    "key file active_sk does not match chain active pk",
                ));
            }
            if sha256(&next_kp.public_bytes()) != chain.active_next_pk_hash() {
                return Err(invalid_chain(
                    "key file next_sk does not match chain next_pk_hash",
                ));
            }
            Ok(Self {
                active_kp,
                next_kp,
                chain,
            })
        })();
        raw.zeroize();
        parse_res
    }
}

fn req_field<'a>(obj: &'a Value, key: &str) -> io::Result<&'a Value> {
    obj.get(key)
        .ok_or_else(|| invalid_chain(format!("missing required field {key:?}")))
}

fn req_str<'a>(obj: &'a Value, key: &str) -> io::Result<&'a str> {
    req_field(obj, key)?
        .as_str()
        .ok_or_else(|| invalid_chain(format!("field {key:?} must be a string")))
}

fn req_u64(obj: &Value, key: &str) -> io::Result<u64> {
    req_field(obj, key)?
        .as_u64()
        .ok_or_else(|| invalid_chain(format!("field {key:?} must be a nonnegative integer")))
}

fn invalid_chain(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_daemon_client_inception_immutable_home_and_terminal_rotation_64() {
        let mut owner = SecretIdentity::create_owner().unwrap();
        assert!(owner.chain().is_unhomed_owner());

        let mut daemon = SecretIdentity::create_daemon(&owner).unwrap();
        assert!(daemon.chain().is_daemon());
        daemon.chain().verify_daemon_owner(owner.chain()).unwrap();

        let peer_id = daemon.id32().to_string();
        let mut client = SecretIdentity::create_client(&peer_id).unwrap();
        assert_eq!(client.chain().home_peer(), Some(peer_id.as_str()));

        // Verify 1-hash board proof works even after rotating client keys.
        let pk_0_b64 = b64_encode(&client.chain().inception().pk_0());
        let next_0_hex = hex_encode(&client.chain().inception().next_pk_hash_0());
        assert!(verify_client_home_one_hash(
            client.id32(),
            &peer_id,
            &pk_0_b64,
            &next_0_hex,
        ));
        assert!(!verify_client_home_one_hash(
            client.id32(),
            owner.id32(),
            &pk_0_b64,
            &next_0_hex,
        ));

        let pin_0 = client.chain().clone();
        assert_eq!(client.rotate(100).unwrap(), 1);
        assert_eq!(client.id32(), pin_0.id32());

        // Pin advancement, historical prefix check, rollback rejection, and fork rejection.
        let pin_1 = client.chain().verify_against_pin(&pin_0, true).unwrap();
        assert_eq!(pin_1.active_key_seq(), 1);
        assert!(pin_0.verify_against_pin(&pin_1, true).is_err());
        assert_eq!(
            pin_0
                .verify_against_pin(&pin_1, false)
                .unwrap()
                .active_key_seq(),
            1
        );

        // Reject any home_peer mutation on rotation (even signed under the committed next key!).
        let other_peer = "33".repeat(32);
        let forged_next = KeyPair::generate().unwrap();
        let forged_hash = sha256(&forged_next.public_bytes());
        let bad_unsigned = Rotation::unsigned_value(
            2,
            &client.next_kp.public_bytes(),
            &forged_hash,
            Some(&other_peer),
            200,
        );
        let bad_sig = client.next_kp.sign(&canon_bytes(&bad_unsigned).unwrap());
        let mut bad_val = client.chain().to_value();
        if let Value::Obj(ref mut top) = bad_val
            && let Some((_, Value::Arr(rots))) = top.iter_mut().find(|(k, _)| k == "rotations")
        {
            rots.push(
                Rotation {
                    key_seq: 2,
                    new_pk: client.next_kp.public_bytes(),
                    next_pk_hash: forged_hash,
                    home_peer: Some(other_peer),
                    hlc: 200,
                    sig: bad_sig,
                }
                .to_value(),
            );
        }
        assert!(KeyChain::from_value(&bad_val).is_err());

        // Owner rotation preserves daemon ownership check against historical key_seq 0.
        owner.rotate(300).unwrap();
        daemon.rotate(400).unwrap();
        daemon.chain().verify_daemon_owner(owner.chain()).unwrap();

        // Sequence 64 is terminal.
        for seq in 2..=MAX_KEY_ROTATIONS {
            assert_eq!(client.rotate(seq as i64 * 10).unwrap(), seq);
        }
        assert_eq!(client.active_key_seq(), 64);
        assert!(client.rotate(9999).is_err());

        // Save/load 0600 key file roundtrip.
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("client.key");
        client.save_0600(&key_path).unwrap();
        let loaded = SecretIdentity::load(&key_path).unwrap();
        assert_eq!(loaded.chain(), client.chain());
    }
}

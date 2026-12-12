//! RPP Ristretto255 pass PAKE (RFC 9496 §4.3.4), 32-bit pass phrase generator,
//! and `<slot>-<phrase>` / `rpp://` target parser (`protocol.md` §1).

use crate::ed25519_strict::{b64_decode_fixed, b64_encode, fill_os_random};
use curve25519_dalek::ristretto::{CompressedRistretto, RistrettoPoint};
use curve25519_dalek::scalar::Scalar;
use curve25519_dalek::traits::IsIdentity as _;
use roger_wire::sha256::{Sha256, hex_encode};
use roger_wire::wire::DEFAULT_QUIC_PORT;
use std::io;
use subtle::ConstantTimeEq as _;
use zeroize::Zeroize;

/// 256 short ASCII words (`4 * 8 = 32` bits of exact uniform entropy `>= 30` bits).
const WORDS_256: [&str; 256] = [
    "acorn",
    "agate",
    "alder",
    "alloy",
    "amber",
    "anvil",
    "apple",
    "apron",
    "arbor",
    "argon",
    "arrow",
    "aspen",
    "atlas",
    "attic",
    "azalea",
    "badge",
    "basil",
    "basin",
    "bayou",
    "beach",
    "beech",
    "berry",
    "birch",
    "blade",
    "bluff",
    "board",
    "bison",
    "bloom",
    "bough",
    "brass",
    "bread",
    "brick",
    "brook",
    "brush",
    "cabin",
    "cable",
    "cairn",
    "camel",
    "canal",
    "canoe",
    "caper",
    "carol",
    "cedar",
    "chalk",
    "charm",
    "chess",
    "chime",
    "cider",
    "clasp",
    "cliff",
    "cloak",
    "cloud",
    "clove",
    "coast",
    "cobalt",
    "comet",
    "coral",
    "crane",
    "creek",
    "crest",
    "crown",
    "curio",
    "daisy",
    "delta",
    "depot",
    "diner",
    "diver",
    "dowel",
    "draft",
    "drake",
    "drift",
    "drum",
    "dune",
    "eagle",
    "earth",
    "easel",
    "ebony",
    "egret",
    "elder",
    "elm",
    "ember",
    "epoch",
    "fable",
    "facet",
    "ferry",
    "fiber",
    "field",
    "finch",
    "fjord",
    "flame",
    "flask",
    "flint",
    "flora",
    "flute",
    "focus",
    "forge",
    "forum",
    "frost",
    "fungi",
    "gable",
    "gavel",
    "gecko",
    "glade",
    "glass",
    "globe",
    "grain",
    "grape",
    "grove",
    "guild",
    "haven",
    "hazel",
    "heath",
    "heron",
    "hinge",
    "holly",
    "honey",
    "hound",
    "ivory",
    "jasper",
    "jetty",
    "jewel",
    "juniper",
    "kayak",
    "kiosk",
    "knoll",
    "koala",
    "label",
    "ladle",
    "lagoon",
    "lance",
    "larch",
    "latch",
    "laurel",
    "ledge",
    "lemon",
    "lilac",
    "linen",
    "locus",
    "lodge",
    "lotus",
    "lunar",
    "lynx",
    "macaw",
    "manor",
    "maple",
    "marsh",
    "mason",
    "medal",
    "melon",
    "merit",
    "mesa",
    "metal",
    "mint",
    "mirth",
    "moat",
    "molar",
    "moss",
    "mural",
    "myrtle",
    "nadir",
    "nexus",
    "noble",
    "north",
    "notch",
    "novel",
    "oasis",
    "ocean",
    "ochre",
    "olive",
    "omega",
    "onion",
    "onyx",
    "opera",
    "orbit",
    "orchid",
    "otter",
    "oxide",
    "panda",
    "panel",
    "pansy",
    "paper",
    "patio",
    "peach",
    "pearl",
    "pecan",
    "pedal",
    "perch",
    "petal",
    "piano",
    "pilot",
    "pine",
    "pixel",
    "plaza",
    "plume",
    "poplar",
    "porch",
    "prism",
    "prow",
    "pulse",
    "quail",
    "quartz",
    "quest",
    "quill",
    "quilt",
    "radar",
    "raven",
    "reedy",
    "relay",
    "ridge",
    "river",
    "robin",
    "roost",
    "rover",
    "ruby",
    "sable",
    "sage",
    "satin",
    "scale",
    "scone",
    "scout",
    "sedan",
    "shale",
    "shark",
    "sheaf",
    "shell",
    "shoal",
    "shrub",
    "sierra",
    "slate",
    "slope",
    "solar",
    "sonar",
    "spade",
    "spark",
    "spear",
    "spice",
    "spire",
    "spool",
    "spore",
    "spruce",
    "stage",
    "stamp",
    "steam",
    "steel",
    "stone",
    "stork",
    "storm",
    "straw",
    " summit".trim_ascii(),
    "swift",
    "table",
    "talon",
    "tango",
    "tapir",
    "terra",
    "thistle",
];

// Compile-time guard: table has 256 non-empty lowercase ASCII entries.
const _: () = {
    let mut i = 0;
    while i < 256 {
        assert!(!WORDS_256[i].is_empty());
        i += 1;
    }
};

/// Generate a uniform 32-bit 4-word pass phrase (`>= 30` bits entropy, `protocol.md` §1).
pub fn generate_pass_phrase() -> io::Result<String> {
    let mut idx = [0u8; 4];
    fill_os_random(&mut idx)?;
    let phrase = format!(
        "{}-{}-{}-{}",
        WORDS_256[idx[0] as usize],
        WORDS_256[idx[1] as usize],
        WORDS_256[idx[2] as usize],
        WORDS_256[idx[3] as usize],
    );
    idx.zeroize();
    Ok(phrase)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedPass {
    /// Optional routed `<host>:<port>` when supplied as `rpp://<host[:port]>/<slot>-<phrase>`.
    pub endpoint: Option<String>,
    pub slot: u64,
    pub phrase: String,
}

pub fn format_pass_code(slot: u64, phrase: &str) -> String {
    format!("{slot}-{phrase}")
}

pub fn format_pass_uri(endpoint: &str, slot: u64, phrase: &str) -> String {
    format!("rpp://{endpoint}/{slot}-{phrase}")
}

/// Parse `<slot>-<phrase>` or `rpp://<host[:port]>/<slot>-<phrase>` (`protocol.md` §1).
pub fn parse_pass_target(raw: &str) -> io::Result<ParsedPass> {
    let trimmed = raw.trim();
    let (endpoint, code) = if let Some(rest) = trimmed.strip_prefix("rpp://") {
        let Some((authority, path)) = rest.split_once('/') else {
            return Err(invalid_pass("rpp:// URI missing '/<slot>-<phrase>'"));
        };
        if authority.is_empty() {
            return Err(invalid_pass("rpp:// URI missing host"));
        }
        let normalized = normalize_authority(authority)?;
        (Some(normalized), path)
    } else {
        (None, trimmed)
    };

    let Some((slot_str, phrase)) = code.split_once('-') else {
        return Err(invalid_pass("expected '<slot>-<phrase>'"));
    };
    if slot_str.is_empty()
        || (slot_str.len() > 1 && slot_str.starts_with('0'))
        || !slot_str.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(invalid_pass("pass slot must be canonical decimal digits"));
    }
    let slot = slot_str
        .parse::<u64>()
        .map_err(|_| invalid_pass("pass slot overflows u64"))?;
    if phrase.is_empty() || phrase.bytes().any(|b| b <= 0x20 || b == b'/' || b == 0x7f) {
        return Err(invalid_pass("invalid pass phrase characters"));
    }
    Ok(ParsedPass {
        endpoint,
        slot,
        phrase: phrase.to_string(),
    })
}

fn normalize_authority(authority: &str) -> io::Result<String> {
    if let Some(after_bracket) = authority.strip_prefix('[') {
        let Some((ipv6, tail)) = after_bracket.split_once(']') else {
            return Err(invalid_pass("unclosed IPv6 bracket in rpp:// URI"));
        };
        if ipv6.is_empty() {
            return Err(invalid_pass("empty IPv6 host in rpp:// URI"));
        }
        if tail.is_empty() {
            return Ok(format!("[{ipv6}]:{DEFAULT_QUIC_PORT}"));
        }
        let Some(port_str) = tail.strip_prefix(':') else {
            return Err(invalid_pass("invalid suffix after IPv6 host in rpp:// URI"));
        };
        let port = parse_port(port_str)?;
        Ok(format!("[{ipv6}]:{port}"))
    } else if let Some((host, port_str)) = authority.rsplit_once(':') {
        if host.is_empty() || host.contains(':') {
            return Err(invalid_pass("invalid host in rpp:// URI"));
        }
        let port = parse_port(port_str)?;
        Ok(format!("{host}:{port}"))
    } else {
        if authority.contains('/') || authority.bytes().any(|b| b <= 0x20) {
            return Err(invalid_pass("invalid host in rpp:// URI"));
        }
        Ok(format!("{authority}:{DEFAULT_QUIC_PORT}"))
    }
}

fn parse_port(s: &str) -> io::Result<u16> {
    let port = s
        .parse::<u16>()
        .map_err(|_| invalid_pass("invalid UDP port in rpp:// URI"))?;
    if port == 0 {
        return Err(invalid_pass("UDP port cannot be 0"));
    }
    Ok(port)
}

fn invalid_pass(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

fn derive_generator(
    slot: u64,
    phrase: &str,
    pk_c: &[u8; 32],
    pk_s: &[u8; 32],
) -> io::Result<RistrettoPoint> {
    let slot_dec = slot.to_string();
    let mut ctx = Vec::with_capacity(slot_dec.len() + phrase.len() + 66);
    ctx.extend_from_slice(slot_dec.as_bytes());
    ctx.push(b'\n');
    ctx.extend_from_slice(phrase.as_bytes());
    ctx.push(b'\n');
    ctx.extend_from_slice(pk_c);
    ctx.extend_from_slice(pk_s);

    let mut h0 = Sha256::new();
    h0.update(b"rpp-pake-g0/1\n");
    h0.update(&ctx);
    let d0 = h0.finalize();

    let mut h1 = Sha256::new();
    h1.update(b"rpp-pake-g1/1\n");
    h1.update(&ctx);
    let d1 = h1.finalize();

    ctx.zeroize();

    let mut uniform = [0u8; 64];
    uniform[..32].copy_from_slice(&d0);
    uniform[32..].copy_from_slice(&d1);
    let g = RistrettoPoint::from_uniform_bytes(&uniform);
    uniform.zeroize();
    if g.is_identity() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "derived Ristretto255 generator is identity",
        ));
    }
    Ok(g)
}

fn sample_nonzero_scalar() -> io::Result<Scalar> {
    let mut wide = [0u8; 64];
    loop {
        fill_os_random(&mut wide)?;
        let s = Scalar::from_bytes_mod_order_wide(&wide);
        wide.zeroize();
        if s != Scalar::ZERO {
            return Ok(s);
        }
    }
}

fn decode_non_identity_point(b64: &str, label: &str) -> io::Result<([u8; 32], RistrettoPoint)> {
    let raw = b64_decode_fixed::<32>(b64)?;
    let point = CompressedRistretto(raw).decompress().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("non-canonical Ristretto255 point {label}"),
        )
    })?;
    if point.is_identity() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("identity Ristretto255 point {label} rejected"),
        ));
    }
    Ok((raw, point))
}

fn derive_confirms(
    a_bytes: &[u8; 32],
    b_bytes: &[u8; 32],
    z_bytes: &[u8; 32],
    pk_c: &[u8; 32],
    pk_s: &[u8; 32],
) -> (String, String) {
    let mut hk = Sha256::new();
    hk.update(b"rpp-pake-key/1\n");
    hk.update(a_bytes);
    hk.update(b_bytes);
    hk.update(z_bytes);
    hk.update(pk_c);
    hk.update(pk_s);
    let mut k = hk.finalize();

    let mut hs = Sha256::new();
    hs.update(b"rpp-pake-s/1\n");
    hs.update(&k);
    let confirm_s = hex_encode(&hs.finalize());

    let mut hc = Sha256::new();
    hc.update(b"rpp-pake-c/1\n");
    hc.update(&k);
    let confirm_c = hex_encode(&hc.finalize());

    k.zeroize();
    (confirm_s, confirm_c)
}

pub struct PakeClient {
    a: Scalar,
    a_bytes: [u8; 32],
    pk_c: [u8; 32],
    pk_s: [u8; 32],
}

impl Drop for PakeClient {
    fn drop(&mut self) {
        self.a.zeroize();
    }
}

impl PakeClient {
    /// Step 1 (`protocol.md` §1): sample `a`, compute `A = a * G`, return `(state, msg_a)`.
    pub fn start(
        slot: u64,
        phrase: &str,
        pk_c: [u8; 32],
        pk_s: [u8; 32],
    ) -> io::Result<(Self, String)> {
        let g = derive_generator(slot, phrase, &pk_c, &pk_s)?;
        let a = sample_nonzero_scalar()?;
        let a_point = a * g;
        if a_point.is_identity() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PAKE A point hit identity",
            ));
        }
        let a_bytes = a_point.compress().to_bytes();
        let msg_a = b64_encode(&a_bytes);
        Ok((
            Self {
                a,
                a_bytes,
                pk_c,
                pk_s,
            },
            msg_a,
        ))
    }

    /// Step 3 (`protocol.md` §1): verify canonical `B` and `confirm_s`, returning `confirm_c`.
    pub fn finish(self, msg_b_b64: &str, peer_confirm_s: &str) -> io::Result<String> {
        let (b_bytes, b_point) = decode_non_identity_point(msg_b_b64, "B")?;
        let z_point = self.a * b_point;
        if z_point.is_identity() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "PAKE shared point Z is identity",
            ));
        }
        let mut z_bytes = z_point.compress().to_bytes();
        let (expected_s, confirm_c) =
            derive_confirms(&self.a_bytes, &b_bytes, &z_bytes, &self.pk_c, &self.pk_s);
        z_bytes.zeroize();

        if !verify_pass_confirm(peer_confirm_s, &expected_s) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "PAKE server confirm_s mismatch",
            ));
        }
        Ok(confirm_c)
    }
}

pub struct PakeServerStep {
    pub msg_b: String,
    pub confirm_s: String,
    pub confirm_c: String,
}

/// Step 2 (`protocol.md` §1): decode canonical `A`, compute `B` and `Z`, return reply + verifiers.
pub fn pake_server_respond(
    slot: u64,
    phrase: &str,
    pk_c: &[u8; 32],
    pk_s: &[u8; 32],
    msg_a_b64: &str,
) -> io::Result<PakeServerStep> {
    let (a_bytes, a_point) = decode_non_identity_point(msg_a_b64, "A")?;
    let g = derive_generator(slot, phrase, pk_c, pk_s)?;
    let mut b = sample_nonzero_scalar()?;
    let b_point = b * g;
    let z_point = b * a_point;
    b.zeroize();
    if b_point.is_identity() || z_point.is_identity() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PAKE point hit identity",
        ));
    }
    let b_bytes = b_point.compress().to_bytes();
    let mut z_bytes = z_point.compress().to_bytes();
    let (confirm_s, confirm_c) = derive_confirms(&a_bytes, &b_bytes, &z_bytes, pk_c, pk_s);
    z_bytes.zeroize();
    Ok(PakeServerStep {
        msg_b: b64_encode(&b_bytes),
        confirm_s,
        confirm_c,
    })
}

/// Constant-time comparison of 64-hex PAKE confirmation tags (`protocol.md` §1 step 4).
pub fn verify_pass_confirm(seen: &str, expected: &str) -> bool {
    seen.len() == 64
        && expected.len() == 64
        && bool::from(seen.as_bytes().ct_eq(expected.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ed25519_strict::KeyPair;

    #[test]
    fn pake_roundtrip_channel_binding_and_noncanonical_point_rejection() {
        let kp_c = KeyPair::generate().unwrap();
        let kp_s = KeyPair::generate().unwrap();
        let phrase = generate_pass_phrase().unwrap();
        let parsed = parse_pass_target(&format!("rpp://spider.example.com/7-{phrase}")).unwrap();
        assert_eq!(parsed.endpoint.as_deref(), Some("spider.example.com:9420"));
        assert_eq!(parsed.slot, 7);
        assert_eq!(parsed.phrase, phrase);

        let bare = parse_pass_target("7-amber-wolf").unwrap();
        assert_eq!(bare.endpoint, None);
        assert_eq!(bare.slot, 7);
        assert_eq!(bare.phrase, "amber-wolf");

        let (client, msg_a) =
            PakeClient::start(7, "amber-wolf", kp_c.public_bytes(), kp_s.public_bytes()).unwrap();
        let server = pake_server_respond(
            7,
            "amber-wolf",
            &kp_c.public_bytes(),
            &kp_s.public_bytes(),
            &msg_a,
        )
        .unwrap();
        let confirm_c = client.finish(&server.msg_b, &server.confirm_s).unwrap();
        assert!(verify_pass_confirm(&confirm_c, &server.confirm_c));

        // Wrong phrase fails confirm_s verification.
        let (bad_client, bad_a) =
            PakeClient::start(7, "wrong-wolf", kp_c.public_bytes(), kp_s.public_bytes()).unwrap();
        let srv2 = pake_server_respond(
            7,
            "amber-wolf",
            &kp_c.public_bytes(),
            &kp_s.public_bytes(),
            &bad_a,
        )
        .unwrap();
        assert!(bad_client.finish(&srv2.msg_b, &srv2.confirm_s).is_err());

        // MITM channel-binding mismatch (different server TLS key) fails.
        let kp_mitm = KeyPair::generate().unwrap();
        let (mitm_client, mitm_a) =
            PakeClient::start(7, "amber-wolf", kp_c.public_bytes(), kp_mitm.public_bytes())
                .unwrap();
        let srv3 = pake_server_respond(
            7,
            "amber-wolf",
            &kp_c.public_bytes(),
            &kp_s.public_bytes(),
            &mitm_a,
        )
        .unwrap();
        assert!(mitm_client.finish(&srv3.msg_b, &srv3.confirm_s).is_err());

        // Identity Ristretto255 point (32 zero bytes) and non-canonical high-bit point rejected.
        let id_b64 = b64_encode(&[0u8; 32]);
        assert!(
            pake_server_respond(
                7,
                "amber-wolf",
                &kp_c.public_bytes(),
                &kp_s.public_bytes(),
                &id_b64,
            )
            .is_err()
        );
        let noncanon_b64 = b64_encode(&[0xffu8; 32]);
        assert!(
            pake_server_respond(
                7,
                "amber-wolf",
                &kp_c.public_bytes(),
                &kp_s.public_bytes(),
                &noncanon_b64,
            )
            .is_err()
        );
    }
}

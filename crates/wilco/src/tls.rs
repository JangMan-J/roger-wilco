//! Inter-peer QUIC transport profile: TLS 1.3 with mutual Ed25519 raw public keys
//! (RFC 7250), ALPN `rpp`, and flow-control windows that keep Stream 0 credit
//! available while bulk streams stall (`protocol.md` §1, `implementation.md` §3.1).
//!
//! The TLS layer authenticates key possession only. Which peer a key belongs to,
//! and whether it is admitted, is decided by the `wilco`/`roger` greeting.

use roger_crypto::ed25519_strict::{KeyPair, validate_public_key_strict, verify_strict};
use roger_wire::wire::RPP_ALPN;
use rustls::client::ResolvesClientCert;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::{CertifiedKey, Signer, SigningKey};
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureAlgorithm, SignatureScheme};
use std::io;
use std::sync::{Arc, RwLock};

/// DER prefix of an Ed25519 SubjectPublicKeyInfo (OID `1.3.101.112`).
const ED25519_SPKI_PREFIX: [u8; 12] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];

const STREAM_RECEIVE_WINDOW: u32 = 4_194_304;
const CONNECTION_RECEIVE_WINDOW: u32 = 67_108_864;
const SEND_WINDOW: u64 = 67_108_864;
const MAX_UNI_STREAMS: u32 = 8;
/// Stream 0 carries control; up to 4 concurrent ACP streams share the link.
const MAX_BIDI_STREAMS: u32 = 5;

/// TLS server name presented by dialers; peers authenticate by key, not by name.
pub const TLS_SERVER_NAME: &str = "rpp";

pub fn ed25519_spki_der(pk: &[u8; 32]) -> Vec<u8> {
    let mut der = Vec::with_capacity(44);
    der.extend_from_slice(&ED25519_SPKI_PREFIX);
    der.extend_from_slice(pk);
    der
}

pub fn ed25519_from_spki_der(der: &[u8]) -> Option<[u8; 32]> {
    let raw = der.strip_prefix(&ED25519_SPKI_PREFIX[..])?;
    raw.try_into().ok()
}

struct RpkSigningKey {
    keypair: Arc<KeyPair>,
}

impl std::fmt::Debug for RpkSigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RpkSigningKey(Ed25519)")
    }
}

impl SigningKey for RpkSigningKey {
    fn choose_scheme(&self, offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
        offered
            .contains(&SignatureScheme::ED25519)
            .then(|| Box::new(RpkSigner(self.keypair.clone())) as Box<dyn Signer>)
    }

    fn public_key(&self) -> Option<rustls::pki_types::SubjectPublicKeyInfoDer<'_>> {
        Some(ed25519_spki_der(&self.keypair.public_bytes()).into())
    }

    fn algorithm(&self) -> SignatureAlgorithm {
        SignatureAlgorithm::ED25519
    }
}

struct RpkSigner(Arc<KeyPair>);

impl std::fmt::Debug for RpkSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RpkSigner(Ed25519)")
    }
}

impl Signer for RpkSigner {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, rustls::Error> {
        Ok(self.0.sign(message).to_vec())
    }

    fn scheme(&self) -> SignatureScheme {
        SignatureScheme::ED25519
    }
}

/// Accepts any strictly valid Ed25519 raw public key and checks CertificateVerify
/// with RFC 8032 §5.1.7 strict verification.
#[derive(Debug)]
struct RpkVerifier;

impl RpkVerifier {
    fn check_key(cert: &CertificateDer<'_>) -> Result<[u8; 32], rustls::Error> {
        let pk = ed25519_from_spki_der(cert.as_ref()).ok_or_else(|| {
            rustls::Error::General("expected Ed25519 SubjectPublicKeyInfo raw public key".into())
        })?;
        validate_public_key_strict(&pk)
            .map_err(|e| rustls::Error::General(format!("rejected Ed25519 key: {e}")))?;
        Ok(pk)
    }

    fn check_signature(
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        if dss.scheme != SignatureScheme::ED25519 {
            return Err(rustls::Error::General(
                "expected Ed25519 CertificateVerify".into(),
            ));
        }
        let pk = Self::check_key(cert)?;
        let sig: [u8; 64] = dss
            .signature()
            .try_into()
            .map_err(|_| rustls::Error::General("expected 64-byte Ed25519 signature".into()))?;
        verify_strict(&pk, message, &sig)
            .map_err(|e| rustls::Error::General(format!("CertificateVerify failed: {e}")))?;
        Ok(HandshakeSignatureValid::assertion())
    }
}

impl ServerCertVerifier for RpkVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Self::check_key(end_entity)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("TLS 1.2 is not offered".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Self::check_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

impl ClientCertVerifier for RpkVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        Self::check_key(end_entity)?;
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("TLS 1.2 is not offered".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Self::check_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

fn certified_key(keypair: &Arc<KeyPair>) -> Arc<CertifiedKey> {
    let spki = CertificateDer::from(ed25519_spki_der(&keypair.public_bytes()));
    Arc::new(CertifiedKey::new(
        vec![spki],
        Arc::new(RpkSigningKey {
            keypair: keypair.clone(),
        }),
    ))
}

// protocol.md §1 fixes key agreement to X25519, P-256 or P-384, which is exactly
// ring's provider; the deprecation only flags its lack of post-quantum groups.
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn tls_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("TLS configuration: {e}"))
}

/// Flow-control isolation: `8 × 4 MiB = 32 MiB < 64 MiB` connection window, so
/// stalled bulk readers leave connection credit for Stream 0.
pub fn transport_config() -> Arc<quinn::TransportConfig> {
    let mut t = quinn::TransportConfig::default();
    t.max_concurrent_bidi_streams(MAX_BIDI_STREAMS.into())
        .max_concurrent_uni_streams(MAX_UNI_STREAMS.into())
        .stream_receive_window(STREAM_RECEIVE_WINDOW.into())
        .receive_window(CONNECTION_RECEIVE_WINDOW.into())
        .send_window(SEND_WINDOW);
    // Keepalive maintains link liveness so a departed peer is detected by the
    // inactivity timeout and its board edge drops (protocol.md §1 permits keepalive).
    t.keep_alive_interval(Some(std::time::Duration::from_secs(2)));
    t.max_idle_timeout(Some(quinn::VarInt::from_u32(10_000).into()));
    Arc::new(t)
}

/// Live-swappable Ed25519 Raw Public Key resolver shared by QUIC server and client configs.
#[derive(Clone, Debug)]
pub struct LiveRpkResolver {
    current: Arc<RwLock<Arc<CertifiedKey>>>,
}

impl LiveRpkResolver {
    pub fn new(keypair: &Arc<KeyPair>) -> Self {
        Self {
            current: Arc::new(RwLock::new(certified_key(keypair))),
        }
    }

    pub fn update(&self, keypair: &Arc<KeyPair>) {
        if let Ok(mut guard) = self.current.write() {
            *guard = certified_key(keypair);
        }
    }

    pub fn public_bytes(&self) -> [u8; 32] {
        let key = self.load();
        ed25519_from_spki_der(key.cert[0].as_ref()).unwrap_or([0; 32])
    }

    fn load(&self) -> Arc<CertifiedKey> {
        self.current
            .read()
            .expect("LiveRpkResolver lock poisoned")
            .clone()
    }
}

impl ResolvesServerCert for LiveRpkResolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.load())
    }

    fn only_raw_public_keys(&self) -> bool {
        true
    }
}

impl ResolvesClientCert for LiveRpkResolver {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        Some(self.load())
    }

    fn has_certs(&self) -> bool {
        true
    }

    fn only_raw_public_keys(&self) -> bool {
        true
    }
}

pub fn server_config(keypair: &Arc<KeyPair>) -> io::Result<quinn::ServerConfig> {
    server_config_live(&LiveRpkResolver::new(keypair))
}

pub fn server_config_live(resolver: &LiveRpkResolver) -> io::Result<quinn::ServerConfig> {
    let mut tls = rustls::ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(tls_err)?
        .with_client_cert_verifier(Arc::new(RpkVerifier))
        .with_cert_resolver(Arc::new(resolver.clone()));
    tls.alpn_protocols = vec![RPP_ALPN.to_vec()];
    let quic = quinn::crypto::rustls::QuicServerConfig::try_from(tls).map_err(tls_err)?;
    let mut cfg = quinn::ServerConfig::with_crypto(Arc::new(quic));
    cfg.transport_config(transport_config());
    Ok(cfg)
}

pub fn client_config(keypair: &Arc<KeyPair>) -> io::Result<quinn::ClientConfig> {
    client_config_live(&LiveRpkResolver::new(keypair))
}

pub fn client_config_live(resolver: &LiveRpkResolver) -> io::Result<quinn::ClientConfig> {
    let mut tls = rustls::ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(tls_err)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(RpkVerifier))
        .with_client_cert_resolver(Arc::new(resolver.clone()));
    tls.alpn_protocols = vec![RPP_ALPN.to_vec()];
    let quic = quinn::crypto::rustls::QuicClientConfig::try_from(tls).map_err(tls_err)?;
    let mut cfg = quinn::ClientConfig::new(Arc::new(quic));
    cfg.transport_config(transport_config());
    Ok(cfg)
}

/// The Ed25519 key the remote end proved during the TLS handshake.
pub fn remote_public_key(conn: &quinn::Connection) -> io::Result<[u8; 32]> {
    let identity = conn
        .peer_identity()
        .ok_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, "no TLS peer key"))?;
    let certs = identity
        .downcast::<Vec<CertificateDer<'static>>>()
        .map_err(|_| io::Error::new(io::ErrorKind::PermissionDenied, "unexpected TLS identity"))?;
    certs
        .first()
        .and_then(|c| ed25519_from_spki_der(c.as_ref()))
        .ok_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, "no Ed25519 raw key"))
}

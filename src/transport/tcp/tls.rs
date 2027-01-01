//! TLS 1.3 with client authentication on `TCP`'s sockets, over rustls (cargo feature `tls`): [`TlsSockets`] is the
//! [`SocketFactory`] that does what `DefaultSocketFactory(SSLContext)` does upstream with a server socket that needs a
//! client certificate. Both sides of every connection present a certificate, and both verify the other's: with
//! rustls-webpki against the roots of their [`TlsConfig`], or, for a [`pinned`](TlsConfig::pinned) configuration,
//! byte for byte against the certificates it trusts.
//!
//! Where the certificates, keys and roots come from is the application's business. [`TlsSockets::replace`] swaps them
//! while the channel runs: the next connection uses the new ones, and established connections are left as they are.
//!
//! Every connection does a full handshake, so the peer's certificate is checked each time: no configuration resumes a
//! TLS session. JSSE, which JGroups runs on, does resume, and accepts a resumed session whose certificate has expired
//! since the full handshake.
//!
//! Where a configuration made with [`new`](TlsConfig::new) is stricter than JGroups:
//! - a certificate a node dials must name, in a subject alternative name, the address dialled or the
//!   [`server_name`](TlsConfig::server_name) the configuration expects. Java's `SSLSocket` checks no name;
//! - certificates are X.509 version 3: webpki refuses a version 1 certificate.
//!
//! [`TlsConfig::pinned`] says where it stands against the JDK.

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, BufWriter};
use tokio::net::TcpListener;
use tokio_rustls::rustls::client::Resumption;
use tokio_rustls::rustls::crypto::{CryptoProvider, ring};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::rustls::server::{NoServerSessionStorage, WebPkiClientVerifier};
use tokio_rustls::rustls::{CertificateError, ClientConfig, Error, RootCertStore, ServerConfig, version};
use tokio_rustls::{TlsAcceptor, TlsConnector};

mod pinned;

use super::socket::{Accepting, Connection, Listener, SocketFactory, SocketOptions, accept_tcp, connect_tcp, listen};
use crate::transport::BoxFuture;

/// The rustls this module is built on: its certificate, key and root store types make a [`TlsConfig`].
pub use tokio_rustls::rustls;

/// How long a handshake may take. A peer that says nothing would otherwise hold its socket, and the sender waiting on
/// an outbound connection, for ever.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// One node's certificate and key, and what it trusts: roots its peers' certificates must chain to, or the
/// certificates themselves ([`pinned`](Self::pinned)). TLS 1.3 only; client authentication is required.
#[derive(Clone)]
pub struct TlsConfig {
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
    server_name: Option<ServerName<'static>>,
}

impl TlsConfig {
    /// `cert_chain` (the node's own certificate first) and `key` are presented both to the peers that connect and to
    /// those connected to; `roots` are the certificate authorities trusted in either direction.
    ///
    /// Fails when the key does not fit the certificate or `roots` is empty.
    pub fn new(cert_chain: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>, roots: RootCertStore) -> Result<TlsConfig, Error> {
        let provider = provider();
        let roots = Arc::new(roots);
        // mandatory unless `allow_unauthenticated` is asked for, which it is not
        let verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
            .build()
            .map_err(|e| Error::General(e.to_string()))?;
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&version::TLS13])?
            .with_client_cert_verifier(verifier)
            .with_single_cert(cert_chain.clone(), key.clone_key())?;
        let client = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&version::TLS13])?
            .with_root_certificates(roots)
            .with_client_auth_cert(cert_chain, key)?;
        Ok(TlsConfig::full_handshakes(client, server))
    }

    /// A node that trusts exactly the certificates in `trusted`, whatever their version: this is for the version 1
    /// certificate Keycloak generates for its cluster, which [`new`](Self::new) cannot take. `cert` and `key` are
    /// the node's own. To rotate, [`replace`](TlsSockets::replace) the configuration with one for the new certificate,
    /// as a Keycloak node does on a reload: it trusts one certificate at a time, so until both ends of a new
    /// connection have reloaded, it is refused. Established connections are left as they are.
    ///
    /// A peer is accepted only when its certificate is byte for byte one of `trusted`, the present time is within that
    /// certificate's validity, and its handshake signature verifies under the certificate's key. There is no path from a
    /// trusted certificate to another one, and no name is checked ([`server_name`](Self::server_name) is only sent).
    ///
    /// Two deliberate deviations from the JDK's trust manager over the same certificate, both refusing what it accepts:
    /// the trusted certificate itself when it has expired or is not yet valid, and a certificate that the trusted one's
    /// key signed but that is not equal to a trusted one.
    ///
    /// Fails when `trusted` is empty, when a certificate cannot be parsed, when the key of a trusted one is of a type no
    /// handshake can be verified with (anything but ECDSA P-256 or P-384, Ed25519 and RSA), or when `key` does not fit
    /// `cert`.
    pub fn pinned(cert: CertificateDer<'static>, key: PrivateKeyDer<'static>, trusted: Vec<CertificateDer<'static>>) -> Result<TlsConfig, Error> {
        let provider = provider();
        let own = pinned::own_key(&provider, cert, key)?;
        let pins = Arc::new(pinned::Pins::new(trusted, provider.signature_verification_algorithms)?);
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&version::TLS13])?
            .with_client_cert_verifier(pins.clone())
            .with_cert_resolver(own.clone());
        let client = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&version::TLS13])?
            .dangerous()
            .with_custom_certificate_verifier(pins)
            .with_client_cert_resolver(own);
        Ok(TlsConfig::full_handshakes(client, server))
    }

    /// The two sides with session resumption off: a resumed session is accepted without its certificate being looked
    /// at again, expired or not.
    fn full_handshakes(mut client: ClientConfig, mut server: ServerConfig) -> TlsConfig {
        server.send_tls13_tickets = 0;
        server.session_storage = Arc::new(NoServerSessionStorage {});
        client.resumption = Resumption::disabled();
        TlsConfig { client: Arc::new(client), server: Arc::new(server), server_name: None }
    }

    /// The name every dialled peer's certificate must carry, for certificates that do not name the nodes' addresses
    /// (one name shared by the cluster, say). Without it, the IP address dialled.
    pub fn server_name(mut self, name: ServerName<'static>) -> TlsConfig {
        self.server_name = Some(name);
        self
    }
}

/// `ring`, which has no post-quantum key exchange: rustls marks it deprecated for that. JGroups on Java 21 offers none
/// either, and `aws-lc-rs`, which does, needs a C toolchain.
fn provider() -> Arc<CryptoProvider> {
    #[allow(deprecated)]
    Arc::new(ring::default_provider())
}

impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsConfig").field("server_name", &self.server_name).finish_non_exhaustive()
    }
}

/// The TLS socket factory. Keep an `Arc` of it to [`replace`](Self::replace) the configuration later.
///
/// ```no_run
/// # use std::sync::Arc;
/// # use jgroups::channel::JChannel;
/// # use jgroups::stack::ProtocolStack;
/// # use jgroups::transport::tcp::tls::{TlsConfig, TlsSockets};
/// # async fn example(stack: ProtocolStack, config: TlsConfig, next: TlsConfig) -> Result<(), Box<dyn std::error::Error>> {
/// let tls = Arc::new(TlsSockets::new(config));
/// let channel = JChannel::builder(stack).socket_factory(tls.clone()).build().await?;
/// channel.connect("demo").await?;
/// // later, when the certificates rotate
/// tls.replace(next);
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct TlsSockets {
    config: Arc<RwLock<TlsConfig>>,
}

impl TlsSockets {
    /// A factory whose connections use `config`.
    pub fn new(config: TlsConfig) -> TlsSockets {
        TlsSockets { config: Arc::new(RwLock::new(config)) }
    }

    /// Uses `config` for every connection made or accepted from now on; established ones keep what they were made with.
    pub fn replace(&self, config: TlsConfig) {
        *self.config.write().unwrap_or_else(|e| e.into_inner()) = config;
    }
}

fn current(config: &RwLock<TlsConfig>) -> TlsConfig {
    config.read().unwrap_or_else(|e| e.into_inner()).clone()
}

impl SocketFactory for TlsSockets {
    fn bind(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Box<dyn Listener>>> {
        Box::pin(async move {
            let listener = listen(addr, options).await?;
            Ok(Box::new(TlsListener { listener, options, config: self.config.clone() }) as Box<dyn Listener>)
        })
    }

    fn connect(&self, addr: SocketAddr, options: SocketOptions) -> BoxFuture<'_, io::Result<Connection>> {
        Box::pin(async move {
            let stream = connect_tcp(addr, options).await?;
            let TlsConfig { client, server_name, .. } = current(&self.config);
            let name = server_name.unwrap_or_else(|| ServerName::IpAddress(addr.ip().into()));
            let stream = within_timeout(TlsConnector::from(client).connect(name, stream)).await?;
            Ok(split(stream))
        })
    }
}

struct TlsListener {
    listener: TcpListener,
    options: SocketOptions,
    config: Arc<RwLock<TlsConfig>>,
}

impl Listener for TlsListener {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    fn accept(&self) -> BoxFuture<'_, io::Result<Accepting>> {
        Box::pin(async move { Ok(self.accept_from().await?.0) })
    }

    fn accept_from(&self) -> BoxFuture<'_, io::Result<(Accepting, Option<SocketAddr>)>> {
        Box::pin(async move {
            let stream = accept_tcp(&self.listener, self.options).await?;
            let peer = stream.peer_addr().ok();
            let acceptor = TlsAcceptor::from(current(&self.config).server);
            let accepting = Box::pin(async move { Ok(split(within_timeout(acceptor.accept(stream)).await?)) }) as Accepting;
            Ok((accepting, peer))
        })
    }
}

/// What a log record says of a refused certificate: rustls's own text quotes from the certificate (its validity, names
/// and purposes), this does not. `None` for any other error.
pub(super) fn certificate_refusal(error: &io::Error) -> Option<&'static str> {
    let Error::InvalidCertificate(error) = error.get_ref()?.downcast_ref::<Error>()? else { return None };
    Some(match error {
        CertificateError::Expired | CertificateError::ExpiredContext { .. } => "the certificate has expired",
        CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. } => "the certificate is not yet valid",
        CertificateError::UnknownIssuer => "the certificate's issuer is not trusted",
        CertificateError::BadSignature => "the certificate's signature does not verify",
        CertificateError::BadEncoding => "the certificate cannot be read",
        _ => "the certificate is not acceptable",
    })
}

async fn within_timeout<T>(handshake: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake).await.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS handshake timed out"))?
}

fn split(stream: impl AsyncRead + AsyncWrite + Send + 'static) -> Connection {
    let (read, write) = tokio::io::split(stream);
    // a frame is written as its length, then its bytes: buffered, a small one leaves as one record
    Connection { read: Box::new(read), write: Box::new(BufWriter::new(write)) }
}

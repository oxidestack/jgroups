//! TLS on `TCP`'s sockets: upstream's `TLSTest`, each certificate check on its own, and replacing the configuration of a
//! running channel. Every key and certificate is made when the test runs.
#![cfg(feature = "tls")]

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::stack::ProtocolStack;
use jgroups::transport::tcp::socket::{Connection, PlainSockets, SocketFactory, SocketOptions};
use jgroups::transport::tcp::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use jgroups::transport::tcp::tls::rustls::{self, CertificateError, Error, RootCertStore};
use jgroups::transport::tcp::tls::{TlsConfig, TlsSockets};
use jgroups::wire::address::Address;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct Ca {
    der: CertificateDer<'static>,
    issuer: Issuer<'static, KeyPair>,
}

#[derive(Clone)]
struct Identity {
    cert: CertificateDer<'static>,
    key: Vec<u8>,
}

impl Identity {
    fn key(&self) -> PrivateKeyDer<'static> {
        PrivatePkcs8KeyDer::from(self.key.clone()).into()
    }
}

fn params(cn: &str, sans: &[&str]) -> CertificateParams {
    let mut params = CertificateParams::new(sans.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap();
    params.distinguished_name.push(DnType::CommonName, cn);
    params
}

fn ca_params() -> CertificateParams {
    let mut params = params("CA", &[]);
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
}

fn ca() -> Ca {
    let key = KeyPair::generate().unwrap();
    let der = ca_params().self_signed(&key).unwrap().der().clone();
    Ca { der, issuer: Issuer::new(ca_params(), key) }
}

impl Ca {
    fn issue(&self, params: CertificateParams) -> Identity {
        let key = KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.issuer).unwrap().der().clone();
        Identity { cert, key: key.serialize_der() }
    }

    fn node(&self, name: &str) -> Identity {
        self.issue(params(name, &["127.0.0.1"]))
    }

    fn expired(&self) -> Identity {
        let mut params = params("expired", &["127.0.0.1"]);
        params.not_before = rcgen::date_time_ymd(2001, 1, 1);
        params.not_after = rcgen::date_time_ymd(2002, 1, 1);
        self.issue(params)
    }

    fn roots(&self) -> RootCertStore {
        let mut roots = RootCertStore::empty();
        roots.add(self.der.clone()).unwrap();
        roots
    }

    fn config(&self, identity: &Identity) -> TlsConfig {
        TlsConfig::new(vec![identity.cert.clone()], identity.key(), self.roots()).unwrap()
    }
}

/// Upstream's rogue: self-signed, under the CA's own name. Not marked as a CA, so that only its signature tells it from
/// a certificate the CA issued.
fn rogue() -> Identity {
    let key = KeyPair::generate().unwrap();
    let cert = params("CA", &["127.0.0.1"]).self_signed(&key).unwrap().der().clone();
    Identity { cert, key: key.serialize_der() }
}

// --- upstream's TLSTest ---

async fn node(name: &str, sockets: Arc<dyn SocketFactory>, initial_hosts: &str) -> JChannel {
    let xml = format!(
        r#"<config><TCP bind_addr="127.0.0.1" port_range="0"/><TCPPING initial_hosts="{initial_hosts}" port_range="0"/>
           <NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout="500" max_join_attempts="1"/></config>"#
    );
    let stack = ProtocolStack::from_xml(&xml).unwrap();
    let channel = JChannel::builder(stack).name(name).socket_factory(sockets).build().await.unwrap();
    // a node that is refused still connects, alone
    channel.connect("tls").await.unwrap();
    channel
}

fn tls(config: TlsConfig) -> Arc<TlsSockets> {
    Arc::new(TlsSockets::new(config))
}

fn hosts(coordinator: &JChannel) -> String {
    let Address::IpAddress { port, .. } = *coordinator.physical_address() else { panic!("TCP's address is an IpAddress") };
    format!("127.0.0.1[{port}]")
}

async fn members(channel: &JChannel) -> Vec<Address> {
    channel.view().await.expect("a view").members
}

/// Every channel of `cluster` has the view of exactly these, and `joiner` is alone.
async fn assert_refused(cluster: &[&JChannel], joiner: &JChannel) {
    tokio::time::sleep(Duration::from_millis(500)).await;
    for channel in cluster {
        let view = members(channel).await;
        assert_eq!(view.len(), cluster.len(), "the refused node must not enter the view");
        assert!(cluster.iter().all(|c| view.contains(c.local_address())));
    }
    assert_eq!(members(joiner).await, vec![joiner.local_address().clone()]);
}

async fn wait_for_view(cluster: &[&JChannel]) {
    for _ in 0..200 {
        let mut agree = true;
        for channel in cluster {
            agree &= members(channel).await.len() == cluster.len();
        }
        if agree {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no common view of {}", cluster.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn only_nodes_with_a_certificate_of_the_ca_form_the_view() {
    let ca = ca();
    let a = node("A", tls(ca.config(&ca.node("A"))), "").await;
    let hosts = hosts(&a);
    let b = node("B", tls(ca.config(&ca.node("B"))), &hosts).await;
    let c = node("C", tls(ca.config(&ca.node("C"))), &hosts).await;
    wait_for_view(&[&a, &b, &c]).await;

    // U: no certificate and no TLS
    let u = node("U", Arc::new(PlainSockets), &hosts).await;
    assert_refused(&[&a, &b, &c], &u).await;
    // O: a self-signed certificate under the CA's name; it trusts the real CA, so only the others' checks stop it
    let o = node("O", tls(ca.config(&rogue())), &hosts).await;
    assert_refused(&[&a, &b, &c], &o).await;

    for channel in [o, u, c, b, a] {
        channel.close().await;
    }
}

// --- each check on its own ---

/// One connection from `client` to a listener of `server`, a byte each way: in TLS 1.3 the client's handshake ends
/// before the server has seen its certificate. Returns what each side got.
async fn exchange(server: &dyn SocketFactory, client: &dyn SocketFactory) -> (io::Result<()>, io::Result<()>) {
    let options = SocketOptions::new(true);
    let listener = server.bind("127.0.0.1:0".parse().unwrap(), options).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept = async {
        let connection = listener.accept().await?.await?;
        byte_each_way(connection, b's').await
    };
    let connect = async { byte_each_way(client.connect(addr, options).await?, b'c').await };
    tokio::time::timeout(Duration::from_secs(20), async { tokio::join!(accept, connect) }).await.expect("neither side hangs")
}

async fn byte_each_way(mut connection: Connection, byte: u8) -> io::Result<()> {
    connection.write.write_all(&[byte]).await?;
    connection.write.flush().await?;
    connection.read.read_u8().await.map(drop)
}

fn tls_error(result: &io::Result<()>) -> &Error {
    let error = result.as_ref().expect_err("the handshake must fail");
    error.get_ref().and_then(|e| e.downcast_ref::<Error>()).unwrap_or_else(|| panic!("not a TLS error: {error}"))
}

fn assert_unknown_certificate(result: &io::Result<()>) {
    let error = tls_error(result);
    assert!(
        matches!(error, Error::InvalidCertificate(CertificateError::UnknownIssuer | CertificateError::BadSignature)),
        "{error:?}"
    );
}

fn assert_expired(result: &io::Result<()>) {
    let error = tls_error(result);
    assert!(
        matches!(error, Error::InvalidCertificate(CertificateError::Expired | CertificateError::ExpiredContext { .. })),
        "{error:?}"
    );
}

#[tokio::test]
async fn two_certificates_of_one_ca_connect() {
    let ca = ca();
    let (server, client) = (tls(ca.config(&ca.node("s"))), tls(ca.config(&ca.node("c"))));
    let (server, client) = exchange(&*server, &*client).await;
    server.unwrap();
    client.unwrap();
}

/// A client that trusts the server and has no certificate of its own.
struct NoCertificate(RootCertStore);

impl SocketFactory for NoCertificate {
    fn bind(
        &self,
        addr: SocketAddr,
        options: SocketOptions,
    ) -> jgroups::transport::BoxFuture<'_, io::Result<Box<dyn jgroups::transport::tcp::socket::Listener>>> {
        Box::pin(async move { PlainSockets.bind(addr, options).await })
    }

    fn connect(&self, addr: SocketAddr, _: SocketOptions) -> jgroups::transport::BoxFuture<'_, io::Result<Connection>> {
        let config = client_config(&[&rustls::version::TLS13], self.0.clone()).with_no_client_auth();
        Box::pin(async move { connect_with(config, addr).await })
    }
}

fn client_config(
    versions: &[&'static rustls::SupportedProtocolVersion],
    roots: RootCertStore,
) -> rustls::ConfigBuilder<rustls::ClientConfig, rustls::client::WantsClientCert> {
    #[allow(deprecated)] // `ring` as the crate uses it
    let provider = rustls::crypto::ring::default_provider();
    rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots)
}

async fn connect_with(config: rustls::ClientConfig, addr: SocketAddr) -> io::Result<Connection> {
    let stream = TcpStream::connect(addr).await?;
    let stream = tokio_rustls::TlsConnector::from(Arc::new(config)).connect(ServerName::from(addr.ip()), stream).await?;
    let (read, write) = tokio::io::split(stream);
    Ok(Connection { read: Box::new(read), write: Box::new(write) })
}

#[tokio::test]
async fn a_client_without_a_certificate_is_refused() {
    let ca = ca();
    let server = tls(ca.config(&ca.node("s")));
    let (server, client) = exchange(&*server, &NoCertificate(ca.roots())).await;
    assert!(matches!(tls_error(&server), Error::NoCertificatesPresented), "{server:?}");
    client.expect_err("the server closes on it");
}

/// TLS 1.2 with a good certificate.
struct Tls12(RootCertStore, Identity);

impl SocketFactory for Tls12 {
    fn bind(
        &self,
        addr: SocketAddr,
        options: SocketOptions,
    ) -> jgroups::transport::BoxFuture<'_, io::Result<Box<dyn jgroups::transport::tcp::socket::Listener>>> {
        Box::pin(async move { PlainSockets.bind(addr, options).await })
    }

    fn connect(&self, addr: SocketAddr, _: SocketOptions) -> jgroups::transport::BoxFuture<'_, io::Result<Connection>> {
        let config = client_config(&[&rustls::version::TLS12], self.0.clone())
            .with_client_auth_cert(vec![self.1.cert.clone()], self.1.key())
            .unwrap();
        Box::pin(async move { connect_with(config, addr).await })
    }
}

#[tokio::test]
async fn a_tls_1_2_client_is_refused() {
    let ca = ca();
    let server = tls(ca.config(&ca.node("s")));
    let (server, client) = exchange(&*server, &Tls12(ca.roots(), ca.node("c"))).await;
    assert!(matches!(tls_error(&server), Error::PeerIncompatible(_)), "{server:?}");
    client.expect_err("no protocol in common");
}

/// `bad` connects to a good server, which must refuse its certificate. It trusts the real CA itself.
async fn refused_as_client(ca: &Ca, bad: &Identity) -> io::Result<()> {
    let (server, client) = (tls(ca.config(&ca.node("s"))), tls(ca.config(bad)));
    let (server, client) = exchange(&*server, &*client).await;
    client.expect_err("the server closes on it");
    server
}

/// A good client connects to a server with `bad`, and must refuse it.
async fn refused_as_server(ca: &Ca, bad: &Identity) -> io::Result<()> {
    let (server, client) = (tls(ca.config(bad)), tls(ca.config(&ca.node("c"))));
    let (server, client) = exchange(&*server, &*client).await;
    server.expect_err("the client closes on it");
    client
}

#[tokio::test]
async fn a_client_with_a_rogue_certificate_under_the_cas_name_is_refused() {
    assert_unknown_certificate(&refused_as_client(&ca(), &rogue()).await);
}

#[tokio::test]
async fn a_server_with_a_rogue_certificate_under_the_cas_name_is_refused() {
    assert_unknown_certificate(&refused_as_server(&ca(), &rogue()).await);
}

#[tokio::test]
async fn a_client_of_another_ca_is_refused() {
    assert_unknown_certificate(&refused_as_client(&ca(), &self::ca().node("other")).await);
}

#[tokio::test]
async fn a_server_of_another_ca_is_refused() {
    assert_unknown_certificate(&refused_as_server(&ca(), &self::ca().node("other")).await);
}

#[tokio::test]
async fn a_client_with_an_expired_certificate_is_refused() {
    let ca = ca();
    assert_expired(&refused_as_client(&ca, &ca.expired()).await);
}

#[tokio::test]
async fn a_server_with_an_expired_certificate_is_refused() {
    let ca = ca();
    assert_expired(&refused_as_server(&ca, &ca.expired()).await);
}

#[tokio::test]
async fn a_dialled_certificate_must_name_the_address_or_the_configured_name() {
    let ca = ca();
    let shared = ca.issue(params("cluster", &["cluster.test"]));
    let (server, client) = exchange(&*tls(ca.config(&shared)), &*tls(ca.config(&ca.node("c")))).await;
    server.expect_err("the client closes on it");
    assert!(
        matches!(
            tls_error(&client),
            Error::InvalidCertificate(CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. })
        ),
        "{client:?}"
    );

    let named = ca.config(&ca.node("c")).server_name(ServerName::try_from("cluster.test").unwrap());
    let (server, client) = exchange(&*tls(ca.config(&shared)), &*tls(named)).await;
    server.unwrap();
    client.unwrap();
}

#[test]
fn a_key_that_is_not_the_certificates_is_refused() {
    let ca = ca();
    let (one, other) = (ca.node("one"), ca.node("other"));
    TlsConfig::new(vec![one.cert], other.key(), ca.roots()).expect_err("the key does not fit");
    TlsConfig::new(vec![other.cert.clone()], other.key(), RootCertStore::empty()).expect_err("nothing to trust");
}

// --- replacing the configuration of a running channel ---

async fn receives(channel: &JChannel, from: &JChannel, text: &[u8]) {
    from.send(Some(channel.local_address().clone()), text.to_vec()).await.unwrap();
    let (_, payload) = tokio::time::timeout(Duration::from_secs(5), channel.receive()).await.expect("delivered").unwrap();
    assert_eq!(payload, text);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_configuration_applies_to_the_next_connection_and_keeps_the_view() {
    let (old, new) = (ca(), ca());
    let sockets_a = tls(old.config(&old.node("A")));
    let sockets_b = tls(old.config(&old.node("B")));
    let a = node("A", sockets_a.clone(), "").await;
    let hosts = hosts(&a);
    let b = node("B", sockets_b.clone(), &hosts).await;
    wait_for_view(&[&a, &b]).await;

    sockets_a.replace(new.config(&new.node("A")));
    sockets_b.replace(new.config(&new.node("B")));
    // the connections between A and B are the ones made before
    assert_eq!(members(&a).await.len(), 2);
    receives(&a, &b, b"after the replacement, b to a").await;
    receives(&b, &a, b"after the replacement, a to b").await;

    // C can only join over connections that A and B make and accept with the new configuration
    let c = node("C", tls(new.config(&new.node("C"))), &hosts).await;
    wait_for_view(&[&a, &b, &c]).await;
    // D, still of the old CA, is no longer let in
    let d = node("D", tls(old.config(&old.node("D"))), &hosts).await;
    assert_refused(&[&a, &b, &c], &d).await;

    for channel in [d, c, b, a] {
        channel.close().await;
    }
}

/// A peer whose kernel takes the connection and which never answers the TLS handshake: `sock_conn_timeout` bounds the
/// TCP connect only, the handshake has its own limit.
#[tokio::test]
async fn a_peer_silent_in_the_tls_handshake_is_given_up_on() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = silent.local_addr().unwrap();
    let ca = ca();
    let client = tls(ca.config(&ca.node("c")));
    let dial = client.connect(addr, SocketOptions::new(true));
    let result = tokio::time::timeout(Duration::from_secs(20), dial).await.expect("the TLS handshake is not bounded");
    assert_eq!(result.err().expect("no handshake").kind(), io::ErrorKind::TimedOut);
}

//! TLS on `TCP`'s sockets: upstream's `TLSTest`, each certificate check on its own, and replacing the configuration of a
//! running channel. Every key and certificate is made when the test runs.
#![cfg(feature = "tls")]

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::stack::ProtocolStack;
use jgroups::transport::tcp::server::TcpServer;
use jgroups::transport::tcp::socket::{Connection, PlainSockets, SocketFactory, SocketOptions};
use jgroups::transport::tcp::tls::rustls::pki_types::pem::PemObject;
use jgroups::transport::tcp::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use jgroups::transport::tcp::tls::rustls::{self, CertificateError, Error, RootCertStore};
use jgroups::transport::tcp::tls::{TlsConfig, TlsSockets};
use jgroups::wire::address::Address;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, PublicKeyData};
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

    /// A certificate that is valid now and has expired after [`expire`].
    fn expiring(&self) -> Identity {
        let mut params = params("expiring", &["127.0.0.1"]);
        params.not_before = rcgen::date_time_ymd(2001, 1, 1);
        params.not_after = rcgen::date_time_ymd(2001, 1, 1) + Duration::from_secs(now() + SHORT - 978_307_200);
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

/// The first member, or one that is to be refused: it asks once and does not wait long for an answer.
async fn node(name: &str, sockets: Arc<dyn SocketFactory>, initial_hosts: &str) -> JChannel {
    connected(name, sockets, initial_hosts, r#"join_timeout="500" max_join_attempts="1""#).await
}

/// A node that is to be let in. A discovery that hears nothing within `join_timeout` makes the node a coordinator on
/// its own for good (the stack has no `MERGE3`), so it waits as long as a loaded host may take; an answer from the
/// coordinator ends the wait.
async fn member(name: &str, sockets: Arc<dyn SocketFactory>, initial_hosts: &str) -> JChannel {
    connected(name, sockets, initial_hosts, r#"join_timeout="10000""#).await
}

async fn connected(name: &str, sockets: Arc<dyn SocketFactory>, initial_hosts: &str, gms: &str) -> JChannel {
    let xml = format!(
        r#"<config><TCP bind_addr="127.0.0.1" port_range="0"/><TCPPING initial_hosts="{initial_hosts}" port_range="0"/>
           <NAKACK2/><UNICAST3/><STABLE/><GMS {gms}/></config>"#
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
    let Address::IpAddress { port, .. } = coordinator.physical_address() else { panic!("TCP's address is an IpAddress") };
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
        assert!(cluster.iter().all(|c| view.contains(&c.local_address())));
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
    let b = member("B", tls(ca.config(&ca.node("B"))), &hosts).await;
    let c = member("C", tls(ca.config(&ca.node("C"))), &hosts).await;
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

// --- a certificate that expires between two connections ---

/// How long an [`expiring`](Ca::expiring) certificate still holds: time enough for the first connection.
const SHORT: u64 = 3;

async fn expire() {
    tokio::time::sleep(Duration::from_secs(SHORT + 1)).await;
}

/// Two connections to one listener, the second after [`expire`], as [`exchange`] makes one. Returns the results of
/// each side for the second.
async fn exchange_over_expiry(server: &dyn SocketFactory, client: &dyn SocketFactory) -> (io::Result<()>, io::Result<()>) {
    let options = SocketOptions::new(true);
    let listener = server.bind("127.0.0.1:0".parse().unwrap(), options).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let once = || async {
        let accept = async { byte_each_way(listener.accept().await?.await?, b's').await };
        let connect = async { byte_each_way(client.connect(addr, options).await?, b'c').await };
        tokio::time::timeout(Duration::from_secs(20), async { tokio::join!(accept, connect) }).await.expect("neither side hangs")
    };
    let (server, client) = once().await;
    server.expect("the certificate still holds");
    client.expect("the certificate still holds");
    expire().await;
    once().await
}

/// A client that keeps the session tickets it is given, which the crate's own does not.
struct KeepsTickets(Arc<rustls::ClientConfig>);

impl SocketFactory for KeepsTickets {
    fn bind(
        &self,
        addr: SocketAddr,
        options: SocketOptions,
    ) -> jgroups::transport::BoxFuture<'_, io::Result<Box<dyn jgroups::transport::tcp::socket::Listener>>> {
        Box::pin(async move { PlainSockets.bind(addr, options).await })
    }

    fn connect(&self, addr: SocketAddr, _: SocketOptions) -> jgroups::transport::BoxFuture<'_, io::Result<Connection>> {
        let config = self.0.clone();
        Box::pin(async move {
            let stream = TcpStream::connect(addr).await?;
            let stream = tokio_rustls::TlsConnector::from(config).connect(ServerName::from(addr.ip()), stream).await?;
            let (read, write) = tokio::io::split(stream);
            Ok(Connection { read: Box::new(read), write: Box::new(write) })
        })
    }
}

/// A server that issues session tickets and takes them back, which the crate's own does not.
fn issues_tickets(ca: &Ca, identity: &Identity) -> TicketServer {
    #[allow(deprecated)] // `ring` as the crate uses it
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(ca.roots()), provider.clone()).build().unwrap();
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(vec![identity.cert.clone()], identity.key())
        .unwrap();
    TicketServer(Arc::new(config))
}

struct TicketServer(Arc<rustls::ServerConfig>);

impl SocketFactory for TicketServer {
    fn bind(
        &self,
        addr: SocketAddr,
        _: SocketOptions,
    ) -> jgroups::transport::BoxFuture<'_, io::Result<Box<dyn jgroups::transport::tcp::socket::Listener>>> {
        Box::pin(async move {
            let listener = tokio::net::TcpListener::bind(addr).await?;
            Ok(Box::new(ImpostorListener(listener, self.0.clone())) as Box<dyn jgroups::transport::tcp::socket::Listener>)
        })
    }

    fn connect(&self, _: SocketAddr, _: SocketOptions) -> jgroups::transport::BoxFuture<'_, io::Result<Connection>> {
        unreachable!("only listens")
    }
}

#[tokio::test]
async fn a_client_whose_certificate_has_expired_since_is_not_let_in_by_resuming() {
    let ca = ca();
    let server = tls(ca.config(&ca.node("s")));
    let expiring = ca.expiring();
    let config = client_config(&[&rustls::version::TLS13], ca.roots())
        .with_client_auth_cert(vec![expiring.cert.clone()], expiring.key())
        .unwrap();
    let (server, client) = exchange_over_expiry(&*server, &KeepsTickets(Arc::new(config))).await;
    assert_expired(&server);
    client.expect_err("the server closes on it");
}

#[tokio::test]
async fn a_server_whose_certificate_has_expired_since_is_not_accepted_by_resuming() {
    let ca = ca();
    let server = issues_tickets(&ca, &ca.expiring());
    let (server, client) = exchange_over_expiry(&server, &*tls(ca.config(&ca.node("c")))).await;
    assert_expired(&client);
    server.expect_err("the client closes on it");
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
    let b = member("B", sockets_b.clone(), &hosts).await;
    wait_for_view(&[&a, &b]).await;

    sockets_a.replace(new.config(&new.node("A")));
    sockets_b.replace(new.config(&new.node("B")));
    // the connections between A and B are the ones made before
    assert_eq!(members(&a).await.len(), 2);
    receives(&a, &b, b"after the replacement, b to a").await;
    receives(&b, &a, b"after the replacement, a to b").await;

    // C can only join over connections that A and B make and accept with the new configuration
    let c = member("C", tls(new.config(&new.node("C"))), &hosts).await;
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

// --- what is logged of a refused connection ---

/// The records of the whole test binary; a test picks its own by the address of its listener.
struct Records(Mutex<Vec<(log::Level, String)>>);

impl log::Log for Records {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        self.0.lock().unwrap().push((record.level(), record.args().to_string()));
    }

    fn flush(&self) {}
}

static RECORDS: Records = Records(Mutex::new(Vec::new()));

fn records_of(server: &Address) -> Vec<(log::Level, String)> {
    let Address::IpAddress { ip, port, .. } = *server else { panic!("TCP's address is an IpAddress") };
    let prefix = format!("JGRP000006: {}: ", SocketAddr::new(ip, port));
    RECORDS.0.lock().unwrap().iter().filter(|(_, text)| text.starts_with(&prefix)).cloned().collect()
}

#[tokio::test]
async fn a_refused_peer_is_logged_once_with_its_address_and_the_reason() {
    log::set_logger(&RECORDS).unwrap();
    log::set_max_level(log::LevelFilter::Trace);
    let ca = ca();
    let sockets = tls(ca.config(&ca.node("s")));
    let (server, _up) = TcpServer::bind_with(sockets, [127, 0, 0, 1].into(), 0, 0, true, true).await.unwrap();
    let Address::IpAddress { ip, port, .. } = *server.local_address() else { panic!("TCP's address is an IpAddress") };
    let addr = SocketAddr::new(ip, port);

    // a port probe: no warning, and it does not use up the address's turn
    drop(TcpStream::connect(addr).await.unwrap());
    wait_until(|| !records_of(server.local_address()).is_empty()).await;

    let expired = ca.expired();
    for _ in 0..5 {
        let refused = tls(ca.config(&expired));
        let connection = refused.connect(addr, SocketOptions::new(true)).await.unwrap();
        byte_each_way(connection, b'c').await.expect_err("the server closes on it");
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let records = records_of(server.local_address());
    let (warnings, others): (Vec<_>, Vec<_>) = records.into_iter().partition(|(level, _)| *level == log::Level::Warn);
    assert_eq!(others.len(), 1, "the probe: {others:?}");
    assert_eq!(others[0].0, log::Level::Trace);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let text = &warnings[0].1;
    let (head, reason) = text.split_once("failed accepting connection from peer 127.0.0.1:").expect("the peer");
    assert_eq!(head, format!("JGRP000006: {addr}: "));
    // the peer's port, then the reason and nothing of the certificate
    assert_eq!(reason.split_once(": ").expect("a reason").1, "the certificate has expired");
    server.stop().await;
}

async fn wait_until(mut done: impl FnMut() -> bool) {
    for _ in 0..200 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("not done in time");
}

// --- pinned certificates: version 1, as Keycloak's database holds it ---

const HOUR: u64 = 3600;

/// One DER value.
fn der(tag: u8, content: &[&[u8]]) -> Vec<u8> {
    let body = content.concat();
    let mut out = vec![tag];
    match body.len() {
        n @ ..0x80 => out.push(n as u8),
        n @ ..0x100 => out.extend([0x81, n as u8]),
        n => out.extend([0x82, (n >> 8) as u8, n as u8]),
    }
    out.extend(body);
    out
}

fn name(cn: &str) -> Vec<u8> {
    let common_name = der(0x06, &[&[0x55, 0x04, 0x03]]);
    der(0x30, &[&der(0x31, &[&der(0x30, &[&common_name, &der(0x0c, &[cn.as_bytes()])])])])
}

/// `GeneralizedTime`, from 2001 on (all these tests need).
fn time(unix: u64) -> Vec<u8> {
    let at = rcgen::date_time_ymd(2001, 1, 1) + Duration::from_secs(unix - 978_307_200);
    let text = format!("{:04}{:02}{:02}{:02}{:02}{:02}Z", at.year(), u8::from(at.month()), at.day(), at.hour(), at.minute(), at.second());
    der(0x18, &[text.as_bytes()])
}

fn now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
}

/// A certificate without version or extensions field, so version 1, signed with SHA-256: `subject`'s key under the name
/// `CN=<cn>`, issued by `signer` under the name `CN=<issuer>`. `rcgen` only writes version 3.
fn version_1(cn: &str, issuer: &str, serial: u8, valid: (u64, u64), subject: &KeyPair, signer: &KeyPair) -> CertificateDer<'static> {
    version_1_of(cn, issuer, serial, valid, &subject.subject_public_key_info(), signer)
}

/// [`version_1`] with the subject's key given as its `SubjectPublicKeyInfo`.
fn version_1_of(cn: &str, issuer: &str, serial: u8, valid: (u64, u64), spki: &[u8], signer: &KeyPair) -> CertificateDer<'static> {
    let algorithm = if signer.algorithm() == &rcgen::PKCS_RSA_SHA256 {
        // sha256WithRSAEncryption, with its NULL parameters
        der(0x30, &[&der(0x06, &[&[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0b]]), &der(0x05, &[])])
    } else {
        // ecdsa-with-SHA256
        der(0x30, &[&der(0x06, &[&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02]])])
    };
    let tbs = der(
        0x30,
        &[
            &der(0x02, &[&[serial]]),
            &algorithm,
            &name(issuer),
            &der(0x30, &[&time(valid.0), &time(valid.1)]),
            &name(cn),
            spki,
        ],
    );
    let signature = rcgen::SigningKey::sign(signer, &tbs).unwrap();
    der(0x30, &[&tbs, &algorithm, &der(0x03, &[&[0], &signature])]).into()
}

fn current_validity() -> (u64, u64) {
    (now() - HOUR, now() + HOUR)
}

/// The certificate Keycloak generates, but for the key type: `CN=jgroups`, self-signed, version 1, no extensions.
fn keycloak_like(valid: (u64, u64)) -> (Identity, KeyPair) {
    let key = KeyPair::generate().unwrap();
    let cert = version_1("jgroups", "jgroups", 1, valid, &key, &key);
    (Identity { cert, key: key.serialize_der() }, key)
}

fn pinned(identity: &Identity, trusted: &[&Identity]) -> TlsConfig {
    let trusted = trusted.iter().map(|i| i.cert.clone()).collect();
    TlsConfig::pinned(identity.cert.clone(), identity.key(), trusted).unwrap()
}

#[tokio::test]
async fn a_pinned_version_1_certificate_connects_both_ways_without_a_name() {
    let (one, _) = keycloak_like(current_validity());
    let (server, client) = exchange(&*tls(pinned(&one, &[&one])), &*tls(pinned(&one, &[&one]))).await;
    server.unwrap();
    client.unwrap();
}

/// What is presented instead of a certificate and its key; the peer's certificate is not looked at.
#[derive(Debug)]
struct Presents(Arc<rustls::sign::CertifiedKey>);

impl Presents {
    fn new(chain: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>) -> Arc<Presents> {
        #[allow(deprecated)] // `ring` as the crate uses it
        let provider = rustls::crypto::ring::default_provider();
        let key = provider.key_provider.load_private_key(key).unwrap();
        Arc::new(Presents(Arc::new(rustls::sign::CertifiedKey::new(chain, key))))
    }
}

impl rustls::client::ResolvesClientCert for Presents {
    fn resolve(&self, _: &[&[u8]], _: &[rustls::SignatureScheme]) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(self.0.clone())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

impl rustls::server::ResolvesServerCert for Presents {
    fn resolve(&self, _: rustls::server::ClientHello<'_>) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(self.0.clone())
    }
}

/// A client or server that takes any peer and presents [`Presents`]: what a peer that does not follow the rules sends.
#[derive(Debug)]
struct Impostor(Arc<Presents>);

#[derive(Debug)]
struct AnyServer;

impl rustls::client::danger::ServerCertVerifier for AnyServer {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        #[allow(deprecated)] // `ring` as the crate uses it
        let provider = rustls::crypto::ring::default_provider();
        provider.signature_verification_algorithms.supported_schemes()
    }
}

impl SocketFactory for Impostor {
    fn bind(
        &self,
        addr: SocketAddr,
        _: SocketOptions,
    ) -> jgroups::transport::BoxFuture<'_, io::Result<Box<dyn jgroups::transport::tcp::socket::Listener>>> {
        Box::pin(async move {
            #[allow(deprecated)] // `ring` as the crate uses it
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            // a server that asks for no client certificate
            let config = rustls::ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_no_client_auth()
                .with_cert_resolver(self.0.clone());
            let listener = tokio::net::TcpListener::bind(addr).await?;
            Ok(Box::new(ImpostorListener(listener, Arc::new(config))) as Box<dyn jgroups::transport::tcp::socket::Listener>)
        })
    }

    fn connect(&self, addr: SocketAddr, _: SocketOptions) -> jgroups::transport::BoxFuture<'_, io::Result<Connection>> {
        let config = client_config(&[&rustls::version::TLS13], RootCertStore::empty());
        let presents = self.0.clone();
        Box::pin(async move {
            let mut config = config.with_client_cert_resolver(presents);
            config.dangerous().set_certificate_verifier(Arc::new(AnyServer));
            connect_with(config, addr).await
        })
    }
}

struct ImpostorListener(tokio::net::TcpListener, Arc<rustls::ServerConfig>);

impl jgroups::transport::tcp::socket::Listener for ImpostorListener {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    fn accept(&self) -> jgroups::transport::BoxFuture<'_, io::Result<jgroups::transport::tcp::socket::Accepting>> {
        Box::pin(async move {
            let (stream, _) = self.0.accept().await?;
            let acceptor = tokio_rustls::TlsAcceptor::from(self.1.clone());
            Ok(Box::pin(async move {
                let (read, write) = tokio::io::split(acceptor.accept(stream).await?);
                Ok(Connection { read: Box::new(read), write: Box::new(write) })
            }) as jgroups::transport::tcp::socket::Accepting)
        })
    }
}

/// A node that pins `good` and holds it refuses `chain` with `key`, in both roles, with an error that `expected` takes.
async fn pinned_refuses(good: &Identity, chain: Vec<CertificateDer<'static>>, key: &[u8], expected: fn(&Error) -> bool) {
    let node = tls(pinned(good, &[good]));
    let bad = || Impostor(Presents::new(chain.clone(), PrivatePkcs8KeyDer::from(key.to_vec()).into()));

    let (server, client) = exchange(&*node, &bad()).await;
    assert!(expected(tls_error(&server)), "the server: {server:?}");
    client.expect_err("the server closes on it");

    let (server, client) = exchange(&bad(), &*node).await;
    assert!(expected(tls_error(&client)), "the client: {client:?}");
    server.expect_err("the client closes on it");
}

fn unknown_issuer(error: &Error) -> bool {
    matches!(error, Error::InvalidCertificate(CertificateError::UnknownIssuer))
}

#[tokio::test]
async fn pinned_takes_the_certificate_from_a_peer_that_checks_nothing() {
    let (good, _) = keycloak_like(current_validity());
    let node = tls(pinned(&good, &[&good]));
    let peer = || Impostor(Presents::new(vec![good.cert.clone()], good.key()));
    let (server, client) = exchange(&*node, &peer()).await;
    server.unwrap();
    client.unwrap();
    let (server, client) = exchange(&peer(), &*node).await;
    server.unwrap();
    client.unwrap();
}

#[tokio::test]
async fn pinned_refuses_the_same_subject_with_another_key() {
    let (good, _) = keycloak_like(current_validity());
    let (other, _) = keycloak_like(current_validity());
    pinned_refuses(&good, vec![other.cert.clone()], &other.key, unknown_issuer).await;
}

#[tokio::test]
async fn pinned_refuses_a_certificate_with_one_byte_changed() {
    let (good, _) = keycloak_like(current_validity());
    // the serial number: subject, key and validity stay, and the JDK accepts such a certificate when its key signed it
    let mut changed = good.cert.to_vec();
    let serial = changed.windows(3).position(|w| w == [0x02, 0x01, 0x01]).unwrap() + 2;
    changed[serial] = 2;
    pinned_refuses(&good, vec![changed.into()], &good.key, unknown_issuer).await;
}

#[tokio::test]
async fn pinned_refuses_the_pinned_certificate_when_it_has_expired_or_is_not_yet_valid() {
    let (expired, _) = keycloak_like((now() - 2 * HOUR, now() - HOUR));
    pinned_refuses(&expired, vec![expired.cert.clone()], &expired.key, |e| {
        matches!(e, Error::InvalidCertificate(CertificateError::ExpiredContext { .. }))
    })
    .await;
    let (early, _) = keycloak_like((now() + HOUR, now() + 2 * HOUR));
    pinned_refuses(&early, vec![early.cert.clone()], &early.key, |e| {
        matches!(e, Error::InvalidCertificate(CertificateError::NotValidYetContext { .. }))
    })
    .await;
}

/// The pinned certificate's key issues another, which comes alone or with its issuer behind it.
#[tokio::test]
async fn pinned_refuses_a_certificate_the_pinned_one_issued() {
    let (good, signer) = keycloak_like(current_validity());
    let key = KeyPair::generate().unwrap();
    let issued = version_1("jgroups", "jgroups", 2, current_validity(), &key, &signer);
    pinned_refuses(&good, vec![issued.clone()], &key.serialize_der(), unknown_issuer).await;
    pinned_refuses(&good, vec![issued, good.cert.clone()], &key.serialize_der(), unknown_issuer).await;
}

#[tokio::test]
async fn pinned_refuses_a_peer_without_the_certificates_private_key() {
    let (good, _) = keycloak_like(current_validity());
    let other = KeyPair::generate().unwrap();
    pinned_refuses(&good, vec![good.cert.clone()], &other.serialize_der(), |e| {
        matches!(e, Error::InvalidCertificate(CertificateError::BadSignature))
    })
    .await;
}

#[tokio::test]
async fn pinned_refuses_a_certificate_it_cannot_parse() {
    let (good, _) = keycloak_like(current_validity());
    let mut trailing = good.cert.to_vec();
    trailing.push(0);
    for unreadable in [b"not a certificate".to_vec(), trailing] {
        pinned_refuses(&good, vec![unreadable.clone().into()], &good.key, unknown_issuer).await;
        // nor can one be configured
        let unreadable = CertificateDer::from(unreadable);
        let config = TlsConfig::pinned(good.cert.clone(), good.key(), vec![good.cert.clone(), unreadable.clone()]);
        assert!(matches!(config, Err(Error::InvalidCertificate(CertificateError::BadEncoding))), "{config:?}");
        TlsConfig::pinned(unreadable, good.key(), vec![good.cert.clone()]).expect_err("as its own");
    }
}

#[tokio::test]
async fn pinned_refuses_a_client_without_a_certificate() {
    let (good, _) = keycloak_like(current_validity());
    let server = tls(pinned(&good, &[&good]));
    // trusts the server by pinning nothing it checks: the client that asks no questions, with no certificate
    let (server, client) = exchange(&*server, &NoCertificateAnyServer).await;
    assert!(matches!(tls_error(&server), Error::NoCertificatesPresented), "{server:?}");
    client.expect_err("the server closes on it");
}

struct NoCertificateAnyServer;

impl SocketFactory for NoCertificateAnyServer {
    fn bind(
        &self,
        addr: SocketAddr,
        options: SocketOptions,
    ) -> jgroups::transport::BoxFuture<'_, io::Result<Box<dyn jgroups::transport::tcp::socket::Listener>>> {
        Box::pin(async move { PlainSockets.bind(addr, options).await })
    }

    fn connect(&self, addr: SocketAddr, _: SocketOptions) -> jgroups::transport::BoxFuture<'_, io::Result<Connection>> {
        let config = client_config(&[&rustls::version::TLS13], RootCertStore::empty());
        Box::pin(async move {
            let mut config = config.with_no_client_auth();
            config.dangerous().set_certificate_verifier(Arc::new(AnyServer));
            connect_with(config, addr).await
        })
    }
}

/// A key of Keycloak's type, RSA 2048, made by `openssl`: `ring` makes none.
fn rsa_key() -> KeyPair {
    let out = std::process::Command::new("openssl")
        .args(["genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"])
        .output()
        .expect("openssl on the PATH");
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let pkcs8 = PrivateKeyDer::from_pem_slice(&out.stdout).unwrap();
    KeyPair::from_der_and_sign_algo(&pkcs8, &rcgen::PKCS_RSA_SHA256).unwrap()
}

fn keycloak_rsa(key: &KeyPair) -> Identity {
    let cert = version_1("jgroups", "jgroups", 1, current_validity(), key, key);
    Identity { cert, key: key.serialize_der() }
}

/// The key in PKCS#1, as Keycloak's database holds it: what the octet string of the PKCS#8 form contains.
fn pkcs1(identity: &Identity) -> PrivateKeyDer<'static> {
    // SEQUENCE, version, rsaEncryption, and the header of the OCTET STRING
    assert_eq!(identity.key[22], 0x04);
    rustls::pki_types::PrivatePkcs1KeyDer::from(identity.key[26..].to_vec()).into()
}

#[tokio::test]
async fn a_pinned_rsa_certificate_connects_with_its_pkcs1_key() {
    let good = keycloak_rsa(&rsa_key());
    let node = || tls(TlsConfig::pinned(good.cert.clone(), pkcs1(&good), vec![good.cert.clone()]).unwrap());
    let (server, client) = exchange(&*node(), &*node()).await;
    server.unwrap();
    client.unwrap();
}

#[tokio::test]
async fn pinned_refuses_a_peer_without_the_rsa_certificates_private_key() {
    let good = keycloak_rsa(&rsa_key());
    pinned_refuses(&good, vec![good.cert.clone()], &rsa_key().serialize_der(), |e| {
        matches!(e, Error::InvalidCertificate(CertificateError::BadSignature))
    })
    .await;
}

#[test]
fn pinned_says_that_the_own_key_is_not_the_certificates() {
    let ecdsa = keycloak_like(current_validity()).0;
    let rsa = keycloak_rsa(&rsa_key());
    let other_rsa = keycloak_rsa(&rsa_key());
    let other_ecdsa = keycloak_like(current_validity()).0;
    // another key of the same type, and one of another type
    for (own, key) in [(&ecdsa, &other_ecdsa), (&rsa, &other_rsa), (&rsa, &ecdsa), (&ecdsa, &rsa)] {
        let error = TlsConfig::pinned(own.cert.clone(), key.key(), vec![own.cert.clone()]).expect_err("the key does not fit");
        assert!(matches!(error, Error::InconsistentKeys(rustls::InconsistentKeys::KeyMismatch)), "{error:?}");
        assert_eq!(error.to_string(), "keys may not be consistent: KeyMismatch");
    }
}

#[test]
fn pinned_needs_a_trusted_certificate_and_the_key_of_its_own() {
    let (good, _) = keycloak_like(current_validity());
    let (other, _) = keycloak_like(current_validity());
    TlsConfig::pinned(good.cert.clone(), good.key(), Vec::new()).expect_err("nothing to trust");
    TlsConfig::pinned(good.cert.clone(), other.key(), vec![good.cert.clone()]).expect_err("the key does not fit");
}

/// Two connections through one listener and one configuration on each side, so that the second could resume the
/// first's session, with four seconds between them. The first succeeds; what each side got of the second is returned.
async fn again_after_four_seconds(server: &dyn SocketFactory, client: &dyn SocketFactory) -> (io::Result<()>, io::Result<()>) {
    let options = SocketOptions::new(true);
    let listener = server.bind("127.0.0.1:0".parse().unwrap(), options).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let connection = || async {
        let accept = async { byte_each_way(listener.accept().await?.await?, b's').await };
        let connect = async { byte_each_way(client.connect(addr, options).await?, b'c').await };
        tokio::join!(accept, connect)
    };
    let (accepted, connected) = connection().await;
    accepted.unwrap();
    connected.unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    connection().await
}

/// A certificate that has expired by the second of [`again_after_four_seconds`]'s connections.
fn about_to_expire() -> Identity {
    keycloak_like((now() - HOUR, now() + 2)).0
}

fn expired(error: &Error) -> bool {
    matches!(error, Error::InvalidCertificate(CertificateError::ExpiredContext { .. }))
}

/// A session is not resumed: resuming would accept the peer again without looking at its certificate.
#[tokio::test]
async fn pinned_checks_the_validity_again_on_the_next_connection() {
    let short = about_to_expire();
    let (server, client) = (tls(pinned(&short, &[&short])), tls(pinned(&short, &[&short])));
    let (accepted, connected) = again_after_four_seconds(&*server, &*client).await;
    assert!(expired(tls_error(&connected)), "{connected:?}");
    accepted.expect_err("the client closes on it");
}

/// A client that keeps the tickets it is given and offers them, as one of one's own making would.
struct Resuming(rustls::ClientConfig);

impl SocketFactory for Resuming {
    fn bind(
        &self,
        addr: SocketAddr,
        options: SocketOptions,
    ) -> jgroups::transport::BoxFuture<'_, io::Result<Box<dyn jgroups::transport::tcp::socket::Listener>>> {
        Box::pin(async move { PlainSockets.bind(addr, options).await })
    }

    fn connect(&self, addr: SocketAddr, _: SocketOptions) -> jgroups::transport::BoxFuture<'_, io::Result<Connection>> {
        // the clone shares the session store
        let config = self.0.clone();
        Box::pin(async move { connect_with(config, addr).await })
    }
}

#[tokio::test]
async fn pinned_server_refuses_an_expired_client_that_asks_to_resume() {
    let short = about_to_expire();
    let mut config = client_config(&[&rustls::version::TLS13], RootCertStore::empty())
        .with_client_cert_resolver(Presents::new(vec![short.cert.clone()], short.key()));
    config.dangerous().set_certificate_verifier(Arc::new(AnyServer));
    let (accepted, _) = again_after_four_seconds(&*tls(pinned(&short, &[&short])), &Resuming(config)).await;
    assert!(expired(tls_error(&accepted)), "{accepted:?}");
}

#[tokio::test]
async fn pinned_client_refuses_an_expired_server_that_offers_resumption() {
    let short = about_to_expire();
    // rustls' server, as it comes, hands out tickets
    let server = Impostor(Presents::new(vec![short.cert.clone()], short.key()));
    let (_, connected) = again_after_four_seconds(&server, &*tls(pinned(&short, &[&short]))).await;
    assert!(expired(tls_error(&connected)), "{connected:?}");
}

/// What a pinned node makes of a peer presenting `cert` and signing with `key`: as the server, then as the client.
async fn presented(node: TlsConfig, cert: &Identity, key: &Identity) -> [io::Result<()>; 2] {
    let node = tls(node);
    let peer = || Impostor(Presents::new(vec![cert.cert.clone()], key.key()));
    let (as_server, _) = exchange(&*node, &peer()).await;
    let (_, as_client) = exchange(&peer(), &*node).await;
    [as_server, as_client]
}

#[tokio::test]
async fn pinned_takes_each_of_two_trusted_certificates_with_its_own_key() {
    let (a, _) = keycloak_like(current_validity());
    let (b, _) = keycloak_like(current_validity());
    for (cert, other) in [(&a, &b), (&b, &a)] {
        for result in presented(pinned(&a, &[&a, &b]), cert, cert).await {
            result.unwrap();
        }
        for result in presented(pinned(&a, &[&a, &b]), cert, other).await {
            assert!(matches!(tls_error(&result), Error::InvalidCertificate(CertificateError::BadSignature)), "{result:?}");
        }
    }
}

/// The validity that counts is the presented certificate's own, in whichever order the two are trusted.
#[tokio::test]
async fn pinned_checks_the_validity_of_the_presented_certificate_of_two() {
    let (live, _) = keycloak_like(current_validity());
    let (old, _) = keycloak_like((now() - 2 * HOUR, now() - HOUR));
    for trusted in [[&live, &old], [&old, &live]] {
        for result in presented(pinned(&live, &trusted), &old, &old).await {
            assert!(expired(tls_error(&result)), "{result:?}");
        }
        for result in presented(pinned(&live, &trusted), &live, &live).await {
            result.unwrap();
        }
    }
}

/// The server refuses TLS 1.2 at the client's hello: the alert the client gets says so.
#[tokio::test]
async fn pinned_server_refuses_a_tls_1_2_client() {
    let (good, _) = keycloak_like(current_validity());
    let (server, client) = exchange(&*tls(pinned(&good, &[&good])), &Tls12(RootCertStore::empty(), ca().node("c"))).await;
    assert!(matches!(tls_error(&server), Error::PeerIncompatible(_)), "{server:?}");
    assert!(matches!(tls_error(&client), Error::AlertReceived(rustls::AlertDescription::ProtocolVersion)), "{client:?}");
}

/// A trusted certificate that no handshake could be verified with is refused when it is configured.
#[test]
fn pinned_refuses_a_trusted_certificate_whose_key_cannot_verify() {
    let (good, signer) = keycloak_like(current_validity());
    let spki = |algorithm: &[u8], key: usize| der(0x30, &[algorithm, &der(0x03, &[&[0, 4], &vec![1; key]])]);
    // id-ecPublicKey on secp521r1, and id-RSASSA-PSS: `ring` verifies with neither
    let p521 = der(0x30, &[&der(0x06, &[&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01]]), &der(0x06, &[&[0x2b, 0x81, 0x04, 0x00, 0x23]])]);
    let pss = der(0x30, &[&der(0x06, &[&[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0a]])]);
    for unusable in [spki(&p521, 132), spki(&pss, 132)] {
        let unusable = version_1_of("jgroups", "jgroups", 1, current_validity(), &unusable, &signer);
        let error = TlsConfig::pinned(good.cert.clone(), good.key(), vec![good.cert.clone(), unusable]).expect_err("can never verify");
        assert_eq!(
            error.to_string(),
            "unexpected error: trusted certificate 1 has a key no handshake can be verified with: it must be ECDSA P-256 or P-384, Ed25519 or RSA"
        );
    }
    for algorithm in [&rcgen::PKCS_ECDSA_P384_SHA384, &rcgen::PKCS_ED25519] {
        let key = KeyPair::generate_for(algorithm).unwrap();
        let cert = version_1("jgroups", "jgroups", 1, current_validity(), &key, &signer);
        TlsConfig::pinned(good.cert.clone(), good.key(), vec![cert]).unwrap();
    }
}

/// Without pinning, a version 1 certificate is refused as it was, even one a trusted authority issued.
#[tokio::test]
async fn a_version_1_certificate_is_refused_unless_pinned() {
    let ca = ca();
    let key = KeyPair::generate().unwrap();
    let cert = version_1("node", "CA", 3, current_validity(), &key, ca.issuer.key());
    TlsConfig::new(vec![cert.clone()], PrivatePkcs8KeyDer::from(key.serialize_der()).into(), ca.roots()).expect_err("as the node's own");
    let (server, client) =
        exchange(&*tls(ca.config(&ca.node("s"))), &Impostor(Presents::new(vec![cert], PrivatePkcs8KeyDer::from(key.serialize_der()).into()))).await;
    assert!(format!("{:?}", tls_error(&server)).contains("UnsupportedCertVersion"), "{server:?}");
    client.expect_err("the server closes on it");
}

#[tokio::test(flavor = "multi_thread")]
async fn pinned_certificates_rotate_on_a_running_channel() {
    let (old, _) = keycloak_like(current_validity());
    let (new, _) = keycloak_like(current_validity());
    let sockets_a = tls(pinned(&old, &[&old]));
    let sockets_b = tls(pinned(&old, &[&old]));
    let a = node("A", sockets_a.clone(), "").await;
    let hosts = hosts(&a);
    let b = member("B", sockets_b.clone(), &hosts).await;
    wait_for_view(&[&a, &b]).await;

    sockets_a.replace(pinned(&new, &[&new]));
    sockets_b.replace(pinned(&new, &[&new]));
    receives(&a, &b, b"after the rotation, b to a").await;
    receives(&b, &a, b"after the rotation, a to b").await;

    let c = member("C", tls(pinned(&new, &[&new])), &hosts).await;
    wait_for_view(&[&a, &b, &c]).await;
    let d = node("D", tls(pinned(&old, &[&old])), &hosts).await;
    assert_refused(&[&a, &b, &c], &d).await;

    for channel in [d, c, b, a] {
        channel.close().await;
    }
}

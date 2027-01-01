//! `rs-node <cert.pem> <key.pem> <trusted.pem> <initial-host> <name>`: one jgroups-rs member over mTLS. The trusted
//! certificate is a CA's, and the peers' certificates all carry the name `jgroups`, which is what this node asks for,
//! as the containers' addresses are not known when the certificates are made. With `PINNED` set, the trusted
//! certificate is the peers' own (`TlsConfig::pinned`). A member that is not the first one dials the first before it
//! joins and prints what came of it; with `PROBE_ONLY` set it then ends. With `NEXT` set to `<name>` of
//! `/c/<name>.pem` and `.key`, it takes that pinned certificate into use when /tmp/rotate appears.

use std::sync::Arc;
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::stack::ProtocolStack;
use jgroups::transport::tcp::socket::{SocketFactory, SocketOptions};
use jgroups::transport::tcp::tls::rustls::RootCertStore;
use jgroups::transport::tcp::tls::rustls::pki_types::pem::PemObject;
use jgroups::transport::tcp::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use jgroups::transport::tcp::tls::{TlsConfig, TlsSockets};
use tokio::io::AsyncReadExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let [_, cert, key, ca, first, name] = &args[..] else { return Err("rs-node <cert> <key> <ca> <initial-host> <name>".into()) };
    let config = if std::env::var_os("PINNED").is_some() {
        pinned(cert, key, ca)?
    } else {
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from_pem_file(ca)?)?;
        TlsConfig::new(vec![CertificateDer::from_pem_file(cert)?], PrivateKeyDer::from_pem_file(key)?, roots)?
            .server_name(ServerName::try_from("jgroups")?)
    };
    let stack = ProtocolStack::from_xml(&format!(
        r#"<config><TCP bind_addr="SITE_LOCAL" bind_port="7800" port_range="0"/>
           <TCPPING initial_hosts="{first}[7800]" port_range="0"/>
           <NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout="3000"/></config>"#
    ))?;
    let sockets = Arc::new(TlsSockets::new(config));
    if !name.starts_with("first-") {
        probe(&sockets, first).await?;
        if std::env::var_os("PROBE_ONLY").is_some() {
            return Ok(());
        }
    }
    if let Ok(next) = std::env::var("NEXT") {
        let sockets = sockets.clone();
        let next = pinned(&format!("/c/{next}.pem"), &format!("/c/{next}.key"), &format!("/c/{next}.pem"))?;
        tokio::spawn(async move {
            while !std::path::Path::new("/tmp/rotate").exists() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            sockets.replace(next);
            println!("rotated");
        });
    }
    let channel = Arc::new(JChannel::builder(stack).name(name).socket_factory(sockets).build().await?);
    let reader = channel.clone();
    tokio::spawn(async move {
        while let Some((_, payload)) = reader.receive().await {
            println!("got {}", String::from_utf8_lossy(&payload));
        }
    });
    channel.connect("tls-join").await?;
    let mut last = None;
    loop {
        if let Some(view) = channel.view().await {
            if last.as_ref() != Some(&view.view_id) {
                let members: Vec<String> = view.members.iter().map(|m| m.print_name()).collect();
                println!("view {} [{}]", view.size(), members.join(", "));
                last = Some(view.view_id.clone());
            }
            if view.size() >= 2
                && let Err(e) = channel.send(None, format!("hello from {name}").into_bytes()).await
            {
                println!("send failed: {e}");
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn pinned(cert: &str, key: &str, trusted: &str) -> Result<TlsConfig, Box<dyn std::error::Error>> {
    let trusted = vec![CertificateDer::from_pem_file(trusted)?];
    Ok(TlsConfig::pinned(CertificateDer::from_pem_file(cert)?, PrivateKeyDer::from_pem_file(key)?, trusted)?)
}

/// A server that takes the handshake waits for the cookie (JGroups for a second); one that does not sends an alert.
async fn probe(sockets: &TlsSockets, host: &str) -> Result<(), Box<dyn std::error::Error>> {
    let addr = tokio::net::lookup_host((host, 7800)).await?.next().ok_or("no address")?;
    let answer = async {
        let mut connection = sockets.connect(addr, SocketOptions::new(true)).await?;
        connection.read.read_u8().await
    };
    match tokio::time::timeout(Duration::from_millis(500), answer).await {
        Err(_) => println!("probe accepted"),
        Ok(Ok(_)) => println!("probe refused: unexpected byte"),
        Ok(Err(e)) => println!("probe refused: {e}"),
    }
    Ok(())
}

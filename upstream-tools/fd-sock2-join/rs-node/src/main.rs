//! `rs-node <initial-host>[,<initial-host>...] <name> [<cert.pem> <key.pem> <ca.pem>]`: the jgroups-rs counterpart of
//! `../Node.java`, over mTLS when given certificates. Every view is printed with the time it was installed.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jgroups::channel::JChannel;
use jgroups::stack::ProtocolStack;
use jgroups::transport::tcp::tls::rustls::RootCertStore;
use jgroups::transport::tcp::tls::rustls::pki_types::pem::PemObject;
use jgroups::transport::tcp::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use jgroups::transport::tcp::tls::{TlsConfig, TlsSockets};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let [_, hosts, name, tls @ ..] = &args[..] else { return Err("rs-node <hosts> <name> [<cert> <key> <ca>]".into()) };
    let hosts = hosts.split(',').map(|h| format!("{h}[7800]")).collect::<Vec<_>>().join(",");
    let fd_sock2 = match std::env::var_os("NO_FD_SOCK2") {
        Some(_) => "",
        None => r#"<FD_SOCK2 offset="50000"/>"#,
    };
    let stack = ProtocolStack::from_xml(&format!(
        r#"<config><TCP bind_addr="SITE_LOCAL" bind_port="7800" port_range="0"/>
           <TCPPING initial_hosts="{hosts}" port_range="0"/>{fd_sock2}
           <FD_ALL3 timeout="60000" interval="5000"/><VERIFY_SUSPECT2/>
           <NAKACK2/><UNICAST3/><STABLE/><GMS join_timeout="3000"/></config>"#
    ))?;
    let mut builder = JChannel::builder(stack).name(name);
    if let [cert, key, ca] = tls {
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from_pem_file(ca)?)?;
        let config =
            TlsConfig::new(vec![CertificateDer::from_pem_file(cert)?], PrivateKeyDer::from_pem_file(key)?, roots)?
                .server_name(ServerName::try_from("jgroups")?);
        builder = builder.socket_factory(Arc::new(TlsSockets::new(config)));
    }
    let channel = builder.build().await?;
    channel.connect("fd-sock2-join").await?;
    let mut last = None;
    loop {
        if let Some(view) = channel.view().await
            && last.as_ref() != Some(&view.view_id)
        {
            let at = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
            let members: Vec<String> = view.members.iter().map(|m| m.print_name()).collect();
            println!("view {} at {at} [{}]", view.size(), members.join(", "));
            last = Some(view.view_id.clone());
        }
        // what is not printed does not add to the detection time
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

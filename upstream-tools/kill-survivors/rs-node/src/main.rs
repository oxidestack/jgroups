//! One jgroups-rs member: `rs-node <config> <cluster> <name>`. Every 100 ms it multicasts a numbered message and sends
//! one to each other member, each destination from its own task, and prints every view and message with its time.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jgroups::channel::JChannel;
use jgroups::conf;
use jgroups::stack::ProtocolStack;
use jgroups::wire::address::Address;
use tokio::task::JoinHandle;

fn log(line: &str) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis());
    println!("{now} {line}");
}

fn sender(channel: Arc<JChannel>, to: Option<Address>, text: String) -> JoinHandle<()> {
    tokio::spawn(async move {
        for n in 0u64.. {
            if let Err(e) = channel.send(to.clone(), format!("{text} {n}").into_bytes()).await {
                log(&format!("send failed: {e}"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let [_, config, cluster, name] = &args[..] else { return Err("rs-node <config> <cluster> <name>".into()) };
    let stack = ProtocolStack::from(conf::parse(&std::fs::read_to_string(config)?)?);
    let channel = Arc::new(JChannel::builder(stack).name(name).build().await?);
    let reader = channel.clone();
    tokio::spawn(async move {
        while let Some((_, payload)) = reader.receive().await {
            log(&format!("got {}", String::from_utf8_lossy(&payload)));
        }
    });
    if let Address::IpAddress { ip, .. } = channel.physical_address() {
        log(&format!("address {ip}"));
    }
    channel.connect(cluster).await?;
    sender(channel.clone(), None, format!("multicast from {name}"));
    let mut unicasts: HashMap<Address, JoinHandle<()>> = HashMap::new();
    let mut last = None;
    loop {
        if let Some(view) = channel.view().await
            && last.as_ref() != Some(&view.view_id)
        {
            let members: Vec<String> = view.members.iter().map(|m| m.print_name()).collect();
            log(&format!("view {} [{}]", view.size(), members.join(", ")));
            last = Some(view.view_id.clone());
            unicasts.retain(|member, task| {
                let stays = view.members.contains(member);
                if !stays {
                    task.abort();
                }
                stays
            });
            let local = channel.address();
            for member in view.members.iter().filter(|m| Some(*m) != local.as_ref()) {
                unicasts
                    .entry(member.clone())
                    .or_insert_with(|| sender(channel.clone(), Some(member.clone()), format!("unicast from {name}")));
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

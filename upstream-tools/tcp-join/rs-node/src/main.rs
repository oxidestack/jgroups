//! One jgroups-rs member: `rs-node <config> <cluster> <name>`. At each view of three it multicasts a line and sends one
//! to each other member; it leaves once /tmp/leave exists. A member's name can reach this node after the view that adds
//! it, so a view is printed again once it reads differently.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use jgroups::channel::JChannel;
use jgroups::conf;
use jgroups::stack::ProtocolStack;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let [_, config, cluster, name] = &args[..] else { return Err("rs-node <config> <cluster> <name>".into()) };
    let stack = ProtocolStack::from(conf::parse(&std::fs::read_to_string(config)?)?);
    let channel = Arc::new(JChannel::builder(stack).name(name).build().await?);
    let reader = channel.clone();
    tokio::spawn(async move {
        while let Some((_, payload)) = reader.receive().await {
            println!("got {}", String::from_utf8_lossy(&payload));
        }
    });
    let watcher = channel.clone();
    let own = name.clone();
    tokio::spawn(async move {
        let mut last = None;
        let mut shown = String::new();
        loop {
            if let Some(view) = watcher.view().await {
                let members: Vec<String> = view.members.iter().map(|m| m.print_name()).collect();
                let line = format!("view {} {} [{}]", view.size(), members[0], members.join(", "));
                if line != shown {
                    println!("{line}");
                    shown = line;
                }
                let new = last.as_ref() != Some(&view.view_id);
                last = Some(view.view_id.clone());
                if new && view.size() == 3 {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if let Err(e) = watcher.send(None, format!("multicast from {own}").into_bytes()).await {
                        println!("send failed: {e}");
                    }
                    let local = watcher.address();
                    for member in view.members.iter().filter(|m| Some(*m) != local.as_ref()) {
                        if let Err(e) = watcher.send(Some(member.clone()), format!("unicast from {own}").into_bytes()).await {
                            println!("send failed: {e}");
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    channel.connect(cluster).await?;
    while !Path::new("/tmp/leave").exists() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    channel.close().await;
    println!("left");
    Ok(())
}

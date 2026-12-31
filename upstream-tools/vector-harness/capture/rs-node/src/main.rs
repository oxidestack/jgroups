//! The jgroups-rs node of a captured mixed cluster: does what `../Node.java` does, over the same stack.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use jgroups::channel::JChannel;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let first = std::env::args().nth(1).as_deref() == Some("first");
    let channel = Arc::new(JChannel::new(&std::fs::read_to_string("/capture/stack.xml")?).await?);
    let received = Arc::new(AtomicUsize::new(0));
    let (reader, count) = (channel.clone(), received.clone());
    tokio::spawn(async move {
        while let Some((src, _)) = reader.receive().await {
            if &src != reader.local_address() {
                count.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    channel.connect("capture").await?;
    for _ in 0..300 {
        if channel.view().await.is_some_and(|v| v.members.len() >= 2) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!("VIEW {:?}", channel.view().await);
    tokio::time::sleep(Duration::from_secs(1)).await;
    for i in 0..20 {
        channel.send(None, format!("m{i}").into_bytes()).await?;
    }
    channel.send(None, vec![0; 2500]).await?;
    for member in channel.view().await.expect("a view").members {
        if &member != channel.local_address() {
            channel.send(Some(member), b"unicast".to_vec()).await?;
        }
    }
    tokio::time::sleep(Duration::from_secs(if first { 14 } else { 9 })).await;
    println!("RECEIVED {} VIEW {:?}", received.load(Ordering::SeqCst), channel.view().await);
    channel.close().await;
    Ok(())
}

//! The jgroups-rs member: `rs-node <config>`. Once the view has two members it sends the other one large messages, both
//! as bytes and as objects, the last ones from several tasks at once so that `RED` has a queue to look at, and says
//! what it got. It leaves once /tmp/leave exists.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use jgroups::channel::{JChannel, UpHandler};
use jgroups::protocols::frag4::Frag4;
use jgroups::protocols::red::Red;
use jgroups::stack::BoxFuture;
use jgroups::wire::address::Address;
use jgroups::wire::message::{Message, ObjectPayload, Payload};
use jgroups::wire::view::Digest;

const SIZE: usize = 1_000_000;
const MEMBERS: i64 = 3000;
const BURST: usize = 200;
const BURST_SIZE: usize = 150_000;
const SENDERS: usize = 10;

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

fn digest() -> Digest {
    Digest { entries: (0..MEMBERS).map(|i| (Address::uuid(1, i + 1), 1000 + i, 2000 + i)).collect() }
}

fn check(msg: &Message) -> String {
    match &msg.payload {
        Payload::Bytes { array: Some(a), offset, length } => {
            let same = a[*offset..*offset + *length] == pattern(*length)[..];
            format!("bytes {length} {}", if same { "ok" } else { "BAD" })
        }
        Payload::Object(Some(ObjectPayload::Digest(d) | ObjectPayload::MutableDigest(d))) => {
            let sum: i64 = d.entries.iter().map(|(_, a, b)| a + b).sum();
            let want: i64 = (0..MEMBERS).map(|i| 3000 + 2 * i).sum();
            format!("object {} {}", d.entries.len(), if sum == want { "ok" } else { "BAD" })
        }
        other => format!("BAD {other:?}"),
    }
}

struct Print;

impl UpHandler for Print {
    fn up<'a>(&'a self, _sender: Address, msg: Message) -> BoxFuture<'a, ()> {
        println!("got {} {}", if msg.dest.is_none() { "multicast" } else { "unicast" }, check(&msg));
        Box::pin(std::future::ready(()))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = std::env::args().nth(1).expect("the stack configuration");
    let channel = Arc::new(JChannel::builder(jgroups::stack::ProtocolStack::from_xml(&std::fs::read_to_string(config)?)?).name("rs").build().await?);
    channel.set_up_handler(Some(Arc::new(Print))).await;
    // a message of this member's own is not the subject
    channel.set_discard_own_messages(true);
    channel.connect("frag4-join").await?;
    let (mut sent, mut viewed) = (false, 0);
    while !Path::new("/tmp/leave").exists() {
        let view = channel.view().await;
        let size = view.as_ref().map_or(0, |v| v.size());
        if size != viewed {
            viewed = size;
            println!("view {size}");
        }
        if let Some(view) = view
            && !sent
            && view.size() == 2
        {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let peer = view.members.iter().find(|m| *m != channel.local_address()).expect("the other member").clone();
            let frag = channel.stack().find::<Frag4>().expect("FRAG4");
            let red = channel.stack().find::<Red>().expect("RED");
            channel.send(None, pattern(SIZE)).await?;
            channel.send(Some(peer.clone()), pattern(SIZE)).await?;
            channel.send_message(Message::object(None, ObjectPayload::Digest(digest()))).await?;
            channel.send_message(Message::object(Some(peer), ObjectPayload::Digest(digest()))).await?;
            let senders: Vec<_> = (0..SENDERS)
                .map(|_| {
                    let channel = channel.clone();
                    tokio::spawn(async move {
                        for _ in 0..BURST / SENDERS {
                            channel.send(None, pattern(BURST_SIZE)).await.expect("send");
                        }
                    })
                })
                .collect();
            for sender in senders {
                sender.await?;
            }
            println!("sent fragments={} dropped={} of={}", frag.sent_fragments(), red.dropped_messages(), red.total_messages());
            sent = true;
        }
        if Path::new("/tmp/report").exists() {
            std::fs::rename("/tmp/report", "/tmp/reported")?;
            let frag = channel.stack().find::<Frag4>().expect("FRAG4");
            let red = channel.stack().find::<Red>().expect("RED");
            println!(
                "report received_fragments={} failures={} pending={} red_enabled={} dropped={} total={}",
                frag.received_fragments(),
                frag.failures(),
                frag.pending(),
                red.is_enabled(),
                red.dropped_messages(),
                red.total_messages()
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    channel.close().await;
    println!("left");
    Ok(())
}

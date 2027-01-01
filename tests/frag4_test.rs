//! The `FRAG4` cases of `FragTest` and `FragmentedMessageTest`
//! (`upstream/tests/junit-functional/org/jgroups/tests/`), over two channels on `SHARED_LOOPBACK`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use jgroups::channel::{JChannel, UpHandler};
use jgroups::protocols::frag4::Frag4;
use jgroups::stack::BoxFuture;
use jgroups::wire::address::Address;
use jgroups::wire::message::{FLAG_OOB, Message, ObjectPayload, Payload};
use jgroups::wire::view::Digest;

const FRAG_SIZE: usize = 24_000;
const WAIT: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Got(Mutex<Vec<Message>>);

impl UpHandler for Got {
    fn up<'a>(&'a self, _sender: Address, msg: Message) -> BoxFuture<'a, ()> {
        self.0.lock().unwrap().push(msg);
        Box::pin(std::future::ready(()))
    }
}

impl Got {
    async fn wait_for(&self, count: usize) -> Vec<Message> {
        tokio::time::timeout(WAIT, async {
            while self.0.lock().unwrap().len() < count {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{count} messages expected, {} came", self.0.lock().unwrap().len()));
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

struct Member {
    channel: JChannel,
    got: Arc<Got>,
}

impl Member {
    fn frag4(&self) -> Arc<Frag4> {
        self.channel.stack().find::<Frag4>().expect("the stack has FRAG4")
    }
}

async fn pair(cluster: &str, frag_size: usize) -> (Member, Member) {
    let xml = format!(
        r#"<config><SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/><NAKACK2/><UNICAST3/><STABLE max_bytes="50000"/>
           <GMS join_timeout="500"/><UFC/><MFC/><FRAG4 frag_size="{frag_size}"/></config>"#
    );
    let mut members = Vec::new();
    for _ in 0..2 {
        let channel = JChannel::new(&xml).await.unwrap();
        let got = Arc::new(Got::default());
        channel.set_up_handler(Some(got.clone())).await;
        channel.connect(cluster).await.unwrap();
        members.push(Member { channel, got });
    }
    let b = members.pop().unwrap();
    let a = members.pop().unwrap();
    tokio::time::timeout(WAIT, async {
        while a.channel.view().await.map(|v| v.size()) != Some(2) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    (a, b)
}

async fn close(a: Member, b: Member) {
    b.channel.close().await;
    a.channel.close().await;
}

fn payload(msg: &Message) -> &[u8] {
    match &msg.payload {
        Payload::Bytes { array: Some(a), offset, length } => &a[*offset..*offset + *length],
        other => panic!("not a BytesMessage: {other:?}"),
    }
}

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

// FragTest#testRegularMessages
#[tokio::test]
async fn regular_messages() {
    let (a, b) = pair("FragTest.regular", FRAG_SIZE).await;
    let big = vec![0u8; 100_000];
    for _ in 0..1000 {
        a.channel.send(Some(b.channel.local_address().clone()), big.clone()).await.unwrap();
    }
    let got = b.got.wait_for(1000).await;
    assert!(got.iter().all(|m| m.length() == big.len()));
    assert_eq!(a.frag4().sent_fragments(), 5000);
    assert_eq!(b.frag4().received_fragments(), 5000);
    close(a, b).await;
}

// FragTest#testMessagesWithOffsets
#[tokio::test]
async fn messages_with_offsets() {
    let (a, b) = pair("FragTest.offsets", FRAG_SIZE).await;
    const SIZE: usize = 100_000;
    let big = pattern(SIZE * 20);
    for i in 0..20 {
        let mut msg = Message::bytes(Some(b.channel.local_address().clone()), big.clone());
        msg.payload = Payload::Bytes { array: Some(big.clone()), offset: i * SIZE, length: SIZE };
        a.channel.send_message(msg).await.unwrap();
    }
    for (i, msg) in b.got.wait_for(20).await.iter().enumerate() {
        assert_eq!(payload(msg), &big[i * SIZE..(i + 1) * SIZE], "message {i}");
    }
    close(a, b).await;
}

// FragTest#testMessageOrdering
#[tokio::test]
async fn message_ordering() {
    let (a, b) = pair("FragTest.ordering", 5000).await;
    let dest = b.channel.local_address().clone();
    for (seqno, size) in [(1u8, 10), (2, 12_000), (3, 10)] {
        a.channel.send(Some(dest.clone()), vec![seqno; size]).await.unwrap();
    }
    let got = b.got.wait_for(3).await;
    assert_eq!(got.iter().map(|m| payload(m)[0]).collect::<Vec<_>>(), [1, 2, 3]);
    close(a, b).await;
}

// FragTest#testFragCorruption
#[tokio::test]
async fn frag_corruption() {
    let (a, b) = pair("FragTest.corruption", 10).await;
    let text = b"this message is supposed to get fragmented by A and defragmented by B";
    let mut msg = Message::bytes(Some(b.channel.local_address().clone()), text.to_vec());
    msg.set_flag(FLAG_OOB);
    a.channel.send_message(msg).await.unwrap();
    assert_eq!(payload(&b.got.wait_for(1).await[0]), text);
    close(a, b).await;
}

/// `FragTest.send`: one multicast and one unicast from A; A gets the multicast, B both, each from A.
async fn send(a: &Member, b: &Member, multicast: Message, unicast: Message) -> Vec<Message> {
    a.channel.send_message(multicast).await.unwrap();
    a.channel.send_message(unicast).await.unwrap();
    let mut all = a.got.wait_for(1).await;
    assert_eq!(all[0].dest, None);
    let at_b = b.got.wait_for(2).await;
    assert!(at_b.iter().any(|m| m.dest.is_none()));
    assert!(at_b.iter().any(|m| m.dest.as_ref() == Some(&b.channel.local_address())));
    all.extend(at_b);
    assert!(all.iter().all(|m| m.src.as_ref() == Some(&a.channel.local_address())));
    all
}

// FragTest#testEmptyMessage
#[tokio::test]
async fn empty_message() {
    let (a, b) = pair("FragTest.empty", FRAG_SIZE).await;
    let unicast = Message::empty(Some(b.channel.local_address().clone()));
    let all = send(&a, &b, Message::empty(None), unicast).await;
    assert!(all.iter().all(|m| m.length() == 0 && m.payload == Payload::Empty));
    assert_eq!(a.frag4().sent_fragments(), 0);
    close(a, b).await;
}

// FragTest#testBytesMessage
#[tokio::test]
async fn bytes_message() {
    let (a, b) = pair("FragTest.bytes", FRAG_SIZE).await;
    let array = pattern(FRAG_SIZE * 2);
    let unicast = Message::bytes(Some(b.channel.local_address().clone()), array.clone());
    let all = send(&a, &b, Message::bytes(None, array.clone()), unicast).await;
    assert!(all.iter().all(|m| payload(m) == array));
    close(a, b).await;
}

/// The object of these cases: of the ones a message of this crate carries, the largest is a digest.
fn digest(members: i64) -> Digest {
    Digest { entries: (1..=members).map(|i| (Address::uuid(i, i), 1000 + i, 2000 + i)).collect() }
}

// FragTest#testObjectMessage
#[tokio::test]
async fn object_message() {
    let (a, b) = pair("FragTest.object", FRAG_SIZE).await;
    let object = ObjectPayload::Digest(digest(3000));
    let unicast = Message::object(Some(b.channel.local_address().clone()), object.clone());
    let all = send(&a, &b, Message::object(None, object.clone()), unicast).await;
    assert!(all.iter().all(|m| m.payload == Payload::Object(Some(object.clone()))));
    // both messages left as several fragments, and B put both together
    assert!(a.frag4().sent_fragments() >= 4);
    assert_eq!(b.frag4().received_fragments(), a.frag4().sent_fragments());
    close(a, b).await;
}

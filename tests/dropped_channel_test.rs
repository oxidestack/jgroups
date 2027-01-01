//! A channel dropped without `disconnect` or `close`: nothing of it stays, and the others see it crash. The one test
//! of this file: it counts the descriptors of the whole process.

use std::time::{Duration, Instant};

use jgroups::channel::JChannel;
use tokio::runtime::{Builder, Runtime};

fn runtime() -> Runtime {
    Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn descriptors() -> usize {
    std::fs::read_dir("/dev/fd").unwrap().count()
}

/// Waits up to 20 s for `what` to come down to `most`, and says where it stands.
fn comes_down_to(most: usize, what: impl Fn() -> usize) -> usize {
    let deadline = Instant::now() + Duration::from_secs(20);
    while what() > most && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    what()
}

fn stack(initial_hosts: &str) -> String {
    format!(
        "<config>\
         <TCP bind_addr=\"127.0.0.1\" bind_port=\"0\" port_range=\"0\"/>\
         <TCPPING initial_hosts=\"{initial_hosts}\" port_range=\"0\"/>\
         <MERGE3 min_interval=\"200\" max_interval=\"400\"/>\
         <FD_SOCK2/>\
         <FD_ALL3 interval=\"100\" timeout=\"1000\"/>\
         <VERIFY_SUSPECT2 timeout=\"200\"/>\
         <pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS/>\
         <UFC/><MFC/><FRAG2/>\
         </config>"
    )
}

fn port(ch: &JChannel) -> u16 {
    match ch.physical_address() {
        jgroups::wire::address::Address::IpAddress { port, .. } => port,
        other => panic!("no port in {other:?}"),
    }
}

#[test]
fn a_dropped_channel_leaves_nothing_and_the_others_see_a_crash() {
    let (ra, rb) = (runtime(), runtime());
    let b = rb.block_on(async {
        let b = JChannel::new(&stack("")).await.unwrap();
        b.connect("dropped").await.unwrap();
        b
    });
    let alone = descriptors();
    let hosts = format!("127.0.0.1[{}]", port(&b));

    // never connected, then connected with a view of two
    for connect in [false, true] {
        let a = ra.block_on(async {
            let a = JChannel::new(&stack(&hosts)).await.unwrap();
            if connect {
                a.connect("dropped").await.unwrap();
                a.send(None, b"before".to_vec()).await.unwrap();
                b.receive().await.unwrap();
            }
            a
        });
        // on a thread of no runtime: `drop` needs none
        std::thread::spawn(move || drop(a)).join().unwrap();
        let tasks = comes_down_to(0, || ra.metrics().num_alive_tasks());
        assert_eq!(tasks, 0, "tasks left, connected: {connect}");
        let deadline = Instant::now() + Duration::from_secs(20);
        while rb.block_on(b.view()).unwrap().size() > 1 {
            assert!(Instant::now() < deadline, "B still counts the dropped channel");
            std::thread::sleep(Duration::from_millis(50));
        }
        let left = comes_down_to(alone, descriptors);
        assert!(left <= alone, "{left} descriptors, {alone} without the dropped channel");
    }
    rb.block_on(b.close());
}

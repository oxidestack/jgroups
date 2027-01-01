//! `RED`, random early drop (`upstream/src/org/jgroups/protocols/RED.java`): as the transport's queue of messages
//! waiting to be sent fills up, messages are dropped before they reach it, with a probability that grows from nothing
//! at `min_threshold` to certainty at `max_threshold`. `NAKACK2` and `UNICAST3` retransmit what they had sent.
//!
//! The queue is [`Transport::send_queue`](crate::transport::Transport::send_queue): on `TCP`, the messages being
//! written or waiting for their connection, against the capacity of JGroups's default bundler. A transport without a
//! queue (`SHARED_LOOPBACK`) switches `RED` off, as a bundler without one does in JGroups.
//!
//! A message marked [`TRANSIENT_FLAG_DONT_BLOCK`] passes whatever the queue holds.

use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::conf::ProtocolConfig;
use crate::stack::{BoxFuture, BuildError, Protocol, ProtocolClass};
use crate::wire::address::Address;
use crate::wire::batch::MessageBatch;
use crate::wire::message::{Message, TRANSIENT_FLAG_DONT_BLOCK};

/// The class name `RED` is known by; JGroups gives it no protocol id, it puts no header on messages.
const NAME: &str = "org.jgroups.protocols.RED";

/// Whether a stack configuration's protocol name means `RED`.
pub(crate) fn is_red(name: &str) -> bool {
    name.strip_prefix("org.jgroups.protocols.").unwrap_or(name) == "RED"
}

/// `RED`'s properties.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RedConfig {
    /// `enabled`: like JGroups, [`Red`] sets it again from the transport's queue when it starts.
    pub enabled: bool,
    /// The fill of the queue, between 0 and 1, up to which no message is dropped.
    pub min_threshold: f64,
    /// The fill of the queue, between 0 and 1, from which every message is dropped.
    pub max_threshold: f64,
    /// The weight of the current size in the average is `2^-weight_factor`.
    pub weight_factor: f64,
}

impl Default for RedConfig {
    fn default() -> RedConfig {
        RedConfig { enabled: true, min_threshold: 0.5, max_threshold: 1.0, weight_factor: 1.0 }
    }
}

impl RedConfig {
    fn apply(mut self, attributes: &ProtocolConfig) -> Result<RedConfig, BuildError> {
        if let Some(v) = attributes.get("enabled") {
            self.enabled = v.trim().eq_ignore_ascii_case("true");
        }
        for (name, field) in [
            ("min_threshold", &mut self.min_threshold),
            ("max_threshold", &mut self.max_threshold),
            ("weight_factor", &mut self.weight_factor),
        ] {
            if let Some(v) = attributes.get(name) {
                *field = v.trim().parse().map_err(|_| BuildError(format!("RED: {name} {v:?} is not a number")))?;
            }
        }
        Ok(self)
    }
}

/// The protocol `RED` with these settings; the attributes a stack configuration gives it override them. A stack XML
/// names it as `<RED/>`, right above the transport.
pub fn class(config: RedConfig) -> ProtocolClass {
    ProtocolClass::new(NAME, move |attributes, context| {
        let transport = context.transport().clone();
        let seed = RandomState::new().hash_one(0u8);
        Ok(Red::new(config.apply(attributes)?, Box::new(move || transport.send_queue()), random(seed)))
    })
}

/// The size of the queue and its capacity.
type Queue = Box<dyn Fn() -> Option<(usize, usize)> + Send + Sync>;
/// A number from 1 to 100, `Util.random(100)`.
type Draw = Box<dyn Fn() -> u64 + Send + Sync>;

/// SplitMix64 over a counter: no lock, and nothing is drawn while the queue is outside the thresholds.
fn random(seed: u64) -> Draw {
    let state = AtomicU64::new(seed);
    Box::new(move || {
        let mut x = state.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (x ^ (x >> 31)) % 100 + 1
    })
}

#[derive(Debug, Default)]
struct State {
    /// The queue size from which messages may be dropped.
    min: i64,
    /// The queue size from which they all are.
    max: i64,
    capacity: usize,
    average: f64,
}

/// `RED`. [`class`] puts it in a stack; `channel.stack().find::<Red>()` finds it there.
pub struct Red {
    config: RedConfig,
    enabled: AtomicBool,
    queue: Queue,
    draw: Draw,
    state: Mutex<State>,
    dropped: AtomicU64,
    total: AtomicU64,
}

impl Red {
    fn new(config: RedConfig, queue: Queue, draw: Draw) -> Arc<Red> {
        Arc::new(Red {
            config,
            enabled: AtomicBool::new(false),
            queue,
            draw,
            state: Mutex::default(),
            dropped: AtomicU64::new(0),
            total: AtomicU64::new(0),
        })
    }

    /// Whether messages are looked at: false until the protocol starts, and on a transport without a queue.
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// `setEnabled`: switches `RED` off, or on again once it has started with a queue.
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }

    /// The capacity of the queue.
    pub fn queue_capacity(&self) -> usize {
        self.state().capacity
    }

    /// The weighted average of the queue's size.
    pub fn average_queue_size(&self) -> f64 {
        self.state().average
    }

    /// How many messages were dropped.
    pub fn dropped_messages(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// How many messages were looked at.
    pub fn total_messages(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    /// `getDropRate()`: the dropped part of the messages looked at.
    pub fn drop_rate(&self) -> f64 {
        self.dropped_messages() as f64 / self.total_messages() as f64
    }

    /// The thresholds in messages.
    #[cfg(test)]
    fn thresholds(&self) -> (i64, i64) {
        let state = self.state();
        (state.min, state.max)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `RED.start()`: the thresholds in messages, from the capacity of the queue.
    fn configure(&self) -> Result<(), BuildError> {
        let queue = (self.queue)();
        self.enabled.store(queue.is_some(), Ordering::Relaxed);
        let Some((_, capacity)) = queue else { return Ok(()) };
        let share = |value: f64, name: &str| {
            if !(0.0..=1.0).contains(&value) {
                return Err(BuildError(format!("{name} ({value:.2}) needs to be in range [0.00..1.00]")));
            }
            Ok((capacity as f64 * value) as i64)
        };
        let (min, max) = (share(self.config.min_threshold, "min_threshold")?, share(self.config.max_threshold, "max_threshold")?);
        let mut state = self.state();
        (state.min, state.max, state.capacity) = (min, max, capacity);
        Ok(())
    }

    /// `RED.down(Message)`: takes the size of the queue into the average and says whether the message is dropped.
    fn drops(&self) -> bool {
        let Some((size, _)) = (self.queue)() else { return false };
        let weight = 2f64.powf(-self.config.weight_factor);
        let (average, min, max) = {
            let mut state = self.state();
            state.average = state.average * (1.0 - weight) + size as f64 * weight;
            (state.average, state.min, state.max)
        };
        self.total.fetch_add(1, Ordering::Relaxed);
        let drop = average > min as f64 && (average >= max as f64 || self.toss(probability(average, min, max)));
        if drop {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        drop
    }

    /// `Util.tossWeightedCoin`: true with about the probability given.
    fn toss(&self, probability: f64) -> bool {
        if probability >= 1.0 {
            return true;
        }
        if probability <= 0.0 {
            return false;
        }
        (self.draw)() < (probability * 100.0) as u64
    }
}

/// `computeDropProbability`: from 0 at `min` to 1 at `max`.
fn probability(average: f64, min: i64, max: i64) -> f64 {
    let p = (average - min as f64) / (max - min) as f64;
    // `Math.min` keeps a NaN, `f64::min` does not
    if p > 1.0 { 1.0 } else { p }
}

impl Protocol for Red {
    fn down_message<'a>(&'a self, msg: Message) -> BoxFuture<'a, Option<Message>> {
        let pass = msg.is_transient_flag_set(TRANSIENT_FLAG_DONT_BLOCK) || !self.is_enabled() || !self.drops();
        Box::pin(std::future::ready(pass.then_some(msg)))
    }

    /// `RED.up(MessageBatch)`: what comes up passes as it is.
    fn up_batch<'a>(&'a self, _sender: Address, batch: MessageBatch) -> BoxFuture<'a, MessageBatch> {
        Box::pin(std::future::ready(batch))
    }

    fn start<'a>(&'a self) -> BoxFuture<'a, Result<(), BuildError>> {
        Box::pin(std::future::ready(self.configure()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    const VECTORS: &str = include_str!("../../tests/vectors/red.vectors");

    /// `name=value` fields of a line.
    fn field<'a>(line: &'a str, name: &str) -> &'a str {
        line.split(' ').find_map(|f| f.strip_prefix(name)?.strip_prefix('=')).unwrap_or_else(|| panic!("no {name} in {line}"))
    }

    fn number(line: &str, name: &str) -> f64 {
        field(line, name).parse().unwrap()
    }

    fn line(start: &str) -> &'static str {
        VECTORS.lines().find(|l| l.starts_with(start)).unwrap_or_else(|| panic!("no line {start}"))
    }

    fn red(config: RedConfig, capacity: usize, draw: u64) -> (Arc<Red>, Arc<AtomicUsize>) {
        let size = Arc::new(AtomicUsize::new(0));
        let queued = size.clone();
        let red = Red::new(config, Box::new(move || Some((queued.load(Ordering::SeqCst), capacity))), Box::new(move || draw));
        red.configure().unwrap();
        (red, size)
    }

    #[test]
    fn defaults_are_javas() {
        let java = line("defaults ");
        let config = RedConfig::default();
        assert_eq!(config.enabled.to_string(), field(java, "enabled"));
        assert_eq!(config.min_threshold, number(java, "min_threshold"));
        assert_eq!(config.max_threshold, number(java, "max_threshold"));
        assert_eq!(config.weight_factor, number(java, "weight_factor"));
        assert_eq!(line("protocol_id"), format!("protocol_id={}", crate::stack::protocol_id(NAME)));
        assert_eq!(line("dont_block="), format!("dont_block={TRANSIENT_FLAG_DONT_BLOCK}"));
    }

    /// Every case of the probe, step by step: Java's thresholds, averages and probabilities, and its decision wherever
    /// chance has no say.
    #[test]
    fn the_same_queue_sizes_give_javas_decisions() {
        let mut current: Option<(Arc<Red>, Arc<AtomicUsize>)> = None;
        let mut steps = 0;
        let mut exact = false;
        for l in VECTORS.lines() {
            if l.starts_with("case=") {
                let config = RedConfig {
                    enabled: true,
                    min_threshold: number(l, "min_threshold"),
                    max_threshold: number(l, "max_threshold"),
                    weight_factor: number(l, "weight_factor"),
                };
                // 2^-n is exact; for another weight factor the JVM's `pow` and the platform's can differ in the last bit
                exact = config.weight_factor.fract() == 0.0;
                // a draw no probability below 1 is above: a step left to chance is kept
                let (red, size) = red(config, number(l, "capacity") as usize, 100);
                assert_eq!(red.thresholds(), (number(l, "min") as i64, number(l, "max") as i64), "{l}");
                current = Some((red, size));
            } else if l.starts_with("step=") {
                let (red, size) = current.as_ref().unwrap();
                size.store(number(l, "step") as usize, Ordering::SeqCst);
                let dropped = red.drops();
                let (average, (min, max)) = (red.average_queue_size(), red.thresholds());
                let close = |a: f64, java: f64| a == java || a.is_nan() && java.is_nan() || !exact && (a - java).abs() <= java.abs() * 1e-14;
                assert!(close(average, number(l, "avg")), "{l}: avg={average}");
                let p = probability(average, min, max);
                assert!(close(p, number(l, "p")), "{l}: p={p}");
                match l.rsplit(' ').next().unwrap() {
                    "drop" => assert!(dropped, "{l}"),
                    "pass" => assert!(!dropped, "{l}"),
                    _ => assert_eq!(dropped, p >= 1.0, "{l}"),
                }
                steps += 1;
            }
        }
        assert_eq!(steps, 75);
    }

    /// `Util.random(100)` draws 1 to 100, so a probability drops less often than it says by one in a hundred.
    #[test]
    fn a_toss_drops_as_often_as_javas() {
        let draws = line("draw_low");
        let (low, high) = (number(draws, "draw_low") as u64, number(draws, "draw_high") as u64);
        let source = random(7);
        let drawn: Vec<u64> = (0..100_000).map(|_| source()).collect();
        assert_eq!((drawn.iter().copied().min(), drawn.iter().copied().max()), (Some(low), Some(high)));

        for l in VECTORS.lines().filter(|l| l.starts_with("coin ")) {
            let p = number(l, "p");
            let yes = (low..=high).filter(|draw| red(RedConfig::default(), 100, *draw).0.toss(p)).count();
            assert_eq!(format!("{:.2}", yes as f64 / high as f64), field(l, "rate"), "{l}");
        }
    }

    #[tokio::test]
    async fn a_message_that_must_not_block_passes_a_full_queue() {
        let (red, size) = red(RedConfig { weight_factor: 0.0, ..RedConfig::default() }, 100, 1);
        size.store(100, Ordering::SeqCst);
        let mut msg = Message::empty(None);
        msg.transient_flags = TRANSIENT_FLAG_DONT_BLOCK;
        assert!(red.down_message(msg).await.is_some());
        assert_eq!(line("dont_block_passed"), format!("dont_block_passed=1 avg={:.1}", red.average_queue_size()));
        assert_eq!(red.total_messages(), 0);
        assert!(red.down_message(Message::empty(None)).await.is_none());
        assert_eq!((red.dropped_messages(), red.total_messages(), red.drop_rate()), (1, 1, 1.0));
        red.set_enabled(false);
        assert!(red.down_message(Message::empty(None)).await.is_some());
    }

    #[test]
    fn a_transport_without_a_queue_switches_red_off() {
        let red = Red::new(RedConfig::default(), Box::new(|| None), random(1));
        red.configure().unwrap();
        assert_eq!(line("no_queue"), format!("no_queue enabled={}", red.is_enabled()));
    }

    #[test]
    fn a_threshold_out_of_range_fails_the_start_with_javas_words() {
        for l in VECTORS.lines().filter(|l| l.starts_with("error ")) {
            let mut words = l.splitn(4, ' ').skip(1);
            let min = words.next().unwrap().parse().unwrap();
            let max = words.next().unwrap().parse().unwrap();
            let config = RedConfig { min_threshold: min, max_threshold: max, ..RedConfig::default() };
            let red = Red::new(config, Box::new(|| Some((0, 100))), random(1));
            assert_eq!(red.configure().unwrap_err().0, words.next().unwrap());
        }
    }

    #[test]
    fn the_attributes_of_a_stack_override_the_settings() {
        let attributes = ProtocolConfig::new("RED").with("min_threshold", "0.25").with("weight_factor", "2");
        let config = RedConfig::default().apply(&attributes).unwrap();
        assert_eq!((config.min_threshold, config.max_threshold, config.weight_factor), (0.25, 1.0, 2.0));
        assert!(RedConfig::default().apply(&ProtocolConfig::new("RED").with("max_threshold", "high")).is_err());
    }

    // RED_Test#testMessageDrops: ten senders against a queue that is not drained fast enough
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn senders_faster_than_the_queue_lose_messages() {
        let size = Arc::new(AtomicUsize::new(0));
        let queued = size.clone();
        let red = Red::new(RedConfig::default(), Box::new(move || Some((queued.load(Ordering::SeqCst), 1024))), random(1));
        red.configure().unwrap();
        let senders: Vec<_> = (0..10)
            .map(|_| {
                let (red, size) = (red.clone(), size.clone());
                tokio::spawn(async move {
                    let mut sent = 0u64;
                    for _ in 0..2000 {
                        if red.down_message(Message::empty(None)).await.is_some() {
                            size.fetch_add(1, Ordering::SeqCst);
                            sent += 1;
                        }
                    }
                    sent
                })
            })
            .collect();
        let mut sent = 0;
        for sender in senders {
            sent += sender.await.unwrap();
        }
        assert!(red.dropped_messages() > 0);
        assert_eq!(sent + red.dropped_messages(), 20_000);
    }
}

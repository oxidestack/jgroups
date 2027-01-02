# Changelog

<!-- markdownlint-configure-file { "MD013": false, "MD024": { "siblings_only": true } } -->

All notable changes to jgroups, newest release first. The layout is
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/)'s, with sections for the crate's users: Action
required, Features, Bug fixes, Performance and Other changes. The versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

The changes since the last release are the release notes of the commits after its tag; a release gathers them into
its section below.

## [0.1.1] - 2027-01-02

Fixes for lost messages, clusters that split on start or after a member died, and sends that blocked, and hardening
against malformed network input. A member that sends far ahead of its receiver no longer slows down. No
code change is needed and the wire format is the same; some behaviour a caller can notice changes, listed under "Other
changes".

### Bug fixes

Security:

- Input from the network is checked and bounded in TCP framing, `FRAG2` reassembly, the `NAKACK2` and `UNICAST3` receive windows, address decoding and retransmission requests, where 0.1.0 could panic or use excessive memory. Upgrading is recommended. (transport, 88000ed; protocols, 1e14efb, b64d2d0, eb733ae; wire, d076d7a)

Lost messages and blocked sends:

- After a peer closed its TCP connection, the next message to it was written into the dead connection and lost, while the send reported success. The connection is now dropped and the next send opens a new one. (transport, b701170)
- Two sends to a peer with no connection yet could open two connections to it, one replacing the other: messages were lost, and a node joining a Java coordinator could form a view of its own. A node now dials a peer once at a time. (transport, 3f8427c)
- A multicast reached only the peers with an open connection, and a member could be unable to send to one it knew only from a view, as two nodes that joined a jgroups-rs coordinator after each other could be. A multicast now goes to every member of the view, and missing addresses are asked of discovery. (protocols, 9bacd17)
- With `MFC` in the stack, `send` blocked for good once the node had multicast `max_credits` bytes (2 MB in the shipped stacks). (protocols, 012e880)
- A send to a host that was gone waited for the operating system's connect timeout, over a minute. It now fails after `sock_conn_timeout` (2 s unless set), or after up to 20 such attempts with `use_acks`. (transport, ecf58bb)

Membership and discovery:

- After a member's host died, dialling it held back `FD_ALL3`'s heartbeats to the members after it in the view, so live members could be suspected and a Java member could end up alone. (protocols, b1745d9)
- With `TCPPING` or `DNS_PING`, nodes started at the same moment could form separate clusters, which stayed apart until a merge. A discovery request now counts as an answer, as in JGroups. (protocols, c810159)
- A joining node could become a second coordinator because one retry of discovery got no answer in time. It now keeps what earlier rounds found, and tries every coordinator found. (protocols, 3cdd725)
- A member could replace its view with an older one that arrived while a newer view was being installed. (protocols, 3375e22)
- An answer about another member, as a JGroups coordinator gives, made that member's address the answering node's: messages to it went to the coordinator until it was heard from. (protocols, dd04996)

### Performance

- A member that sent unicasts faster than they were acknowledged slowed down with the number in flight, since every acknowledgement counted all of them again. An acknowledgement now costs what it confirms; so does the purge of multicasts every member has received. Two members on `SHARED_LOOPBACK`, each sending the other 100,000 unicasts at once, took 16 to 22 s and now take 0.7 s (three runs each, release build, arm64 Linux container with 4 CPUs, on a machine busy with other work). (protocols, #50)

### Other changes

Behaviour a caller may notice, each as JGroups 5.2.28 behaves unless noted (protocols, 9bacd17):

- `TCPPING` reads `send_cache_on_join`, on by default: a coordinator tells a joiner where the members are, and them where it is. It also keeps and asks the hosts it learns of, beyond `initial_hosts`.
- `Tcp::send_wire(None, ..)`, which the channel's multicasts use, goes to the members of the view instead of whatever connections are open (before the first view, to every address known). It dials the members it has no connection to without waiting for them; what waits for such a dial is held in a bounded queue and left to retransmission when it does not fit. Connections to members that left the view are closed.
- With `TCPPING` or `DNS_PING`, a node answers discovery as not being a server until it has its first view.

Limits that JGroups does not have (b64d2d0, a3c8434, eb733ae, d076d7a):

- A message more than 1048576 seqnos past the last delivered one from its sender is not stored. The receiver asks for it again as its window moves.
- One retransmission request names at most 65536 messages, also when `max_xmit_req_size` is 0.
- The addresses copied out of one frame may carry at most 16 MiB of extended address data.

### Known limits

- The queues of a slow receiver are unbounded: messages an application has not yet taken from `receive()`, or that wait for its handler, are kept in memory. `UFC` and `MFC` do not slow the senders down for it, since credits go back before the application takes a message.
- A write to an open TCP connection has no timeout: a peer that keeps its connection open and stops reading can hold back the send writing to it.

[0.1.1]: https://github.com/oxidestack/jgroups/compare/v0.1.0...v0.1.1

## [0.1.0] - 2026-11-19

The first release, published to crates.io from the commit tagged `v0.1.0`. It has no earlier version to upgrade from.

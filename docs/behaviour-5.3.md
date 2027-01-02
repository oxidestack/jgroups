# Behaviour of JGroups 5.3 in the ported classes

Every change of behaviour between `jgroups-5.2.28.Final` and `jgroups-5.3.16.Final` in a class the crate ports, and
where the crate stands. The hunks are listed by this command, in `upstream/` with both tags fetched; the table
[by class](#every-hunk-by-class) accounts for its output. `RELAY` and JMX are outside the port. The wire format's
changes are in the [upgrade guide](guide/upgrading.md). Java sources are named by class; paths in the crate are under
`src/`.

```sh
git diff -w -U0 jgroups-5.2.28.Final jgroups-5.3.16.Final -- src/org/jgroups |
  awk '/^diff --git/{file=substr($4,19)} /^@@/{print file, $3}'
```

## Ported

| Change in JGroups | Java | In the crate |
|---|---|---|
| Control messages carry `NO_FC`; views and stability messages also `NO_RELAY`; a join answer sent with a view change is not `OOB` | `GMS`, `GmsImpl`, `NAKACK2`, `STABLE`, `UNICAST3` | `protocols/` |
| `return_entire_cache`: one discovery response listing every known member of the view | `Discovery.handle` | `protocols/discovery/mod.rs` |
| `max_rank_to_reply` | `Discovery.handle` | `protocols/discovery/mod.rs` |
| Time attributes take `ms`, `s`, `m`, `h`, `d` | `PropertyConverters`, `Util.readDurationLong` | `conf/convert.rs` |
| `NAKACK2.max_xmit_req_size` defaults to 1024 | `NAKACK2` | `protocols/nakack2.rs` |
| `TCPPING`: hosts without a port, separated by white space too, and `initial_hosts_file` | `TCPPING`, `Util.parseCommaDelimitedHostsInto` | `protocols/discovery/tcpping.rs` |
| A message batch has no `MIXED` mode; its mode is set once | `MessageBatch` | `wire/batch.rs` |
| `TCP.tcp_nodelay` defaults to false; a frame is written to the socket at once, length and payload together | `BasicTCP` | `transport/tcp/` |
| A connection that is refused is closed without a `FAIL` answer | `BaseServer`, `TcpServer` | `transport/tcp/server.rs` |
| A dial that times out ends the send instead of being tried again | `BaseServer.getConnection` | `transport/tcp/server.rs` |
| A view change closes the connections to those outside it | `BaseServer.retainAll` | `transport/tcp/mod.rs` |
| A round-trip-time request is answered when `rtt.enabled` is set, with `rtt.oob` (default off) | `TP`, `RTT.handleRequest` | `transport/tp.rs`, `stack/running.rs` |
| A connected channel keeps its name | `JChannel.setName` | `channel.rs` |
| `send_cache_on_join` | `Discovery` | `protocols/discovery/` |
| `MFC` drops a `DONT_BLOCK` multicast it has no credits for, where another waits | `MFC.handleDownMessage` | `protocols/fc/mfc.rs` |
| `max_block_time` defaults to 5000 ms and `min_threshold` to 0.20 | `FlowControl` | `protocols/fc/flow_control.rs` |
| A `TpHeader` already on a message is kept | `TP.down` | `transport/tp.rs` |
| `Membership.nextCoord`, `Responses.add`, `clear`, `done` | `Membership`, `Responses` | `util/membership.rs`, `protocols/discovery/responses.rs` |
| `DONT_BLOCK` on acks, retransmissions and requests for the first seqno; on the verification messages; on `INFO` and `VIEW_RSP`; on `FD_SOCK2`'s `UNSUSPECT`; on retransmissions, requests for them and the highest seqno of `NAKACK2`; on `STABILITY`, credits and the cached discovery response; on the messages of `GMS` | `UNICAST3`, `VERIFY_SUSPECT2`, `MERGE3`, `FD_SOCK2`, `NAKACK2`, `STABLE`, `FlowControl`, `Discovery`, `GMS`, `CoordGmsImpl`, `Leaver` | `protocols/` |
| A full send queue drops a message marked `DONT_BLOCK`, and any message with `drop_when_full` | `TransferQueueBundler.send` | `transport/tcp/outgoing.rs` |

`tests/behaviour_5_3_test.rs` and `tests/tcp_5_3_test.rs` hold the flags, the time attributes, the hosts, `TCP`'s
answers, the name and the round-trip-time response to tables recorded from the jar.

## Not ported

| Change in JGroups | Java | Why |
|---|---|---|
| The measuring side of round-trip times (`RTT.rtt`, `num_reqs`, `size`, `timeout`) | `RTT` | A management operation |
| The delivery loop goes round again while a window still yields a batch | `NAKACK2`, `UNICAST3` | The crate removes everything deliverable at once |
| `TCPPING` finds `initial_hosts_file` on the class path too, and warns of a `bind_port` of 0 | `TCPPING` | The crate reads a file path |
| `UNICAST3` treats any multicast destination, not only none, as not its own; it keeps the destination a message was sent to as the source of its answers, and connections of other sites apart | `UNICAST3` | Multicast addresses and site addresses are `RELAY`'s |
| A multicast address bypasses flow control as no destination does | `FlowControl` | `RELAY` only |
| `MBR_UNREACHABLE`, `IS_LOCAL`, `IS_LOCAL_SITEMASTER` events | `Event`, `Address`, `FORK`, `RequestCorrelator` | Raised for `RELAY` only |
| `JChannel.down(Message, boolean)` and `Protocol.down(Message, boolean)` on an executor | `JChannel`, `Protocol`, `ProtocolStack`, `TP` | An `async` send is what this crate has |
| Size suffixes `kib`, `mib`, `gib` | `Util.readBytes` | Unreachable in the jar: `k`, `m` and `g` are looked for first |
| `stagger_timeout` | `Discovery` | Not ported (present before 5.3) |
| `TCP.tls.*`: an `SSLContext` of the application's, reloading key stores | `TLS`, `SslContextFactory` | The crate takes a socket factory instead |
| The non-blocking send queue of a connection | `TcpConnectionNonBlocking`, `TcpBaseServer` | Not ported (present before 5.3) |
| Lock and concurrency refactoring, `LongAdder` counters, message and batch statistics, thread pools, virtual threads, thread names, reference counting, `toString`, accessors and new Java API (`printHostAddress`, `parseHost`, `addressToString`, `writeList`, `clearHeaders`, `findProtocol` upwards) | any | Internal, monitoring or Java API; no behaviour of a member |

## Every hunk, by class

The command prints 1068 hunks: 572 in the classes of this table, 496 in classes the crate does not port. "Rows above"
are the two tables before this one.

| Class | Hunks | Where they went |
|---|---|---|
| `pbcast.GMS` | 36 | Control flags and `nextCoord` ported; `DONT_BLOCK`; locking and `view` installation rearranged, statistics |
| `pbcast.NAKACK2` | 39 | Control flags and `max_xmit_req_size` ported; `DONT_BLOCK`; delivery loop (rows above); logging, statistics, reference counting |
| `pbcast.STABLE` | 17 | Flags ported; `DONT_BLOCK`; counters |
| `pbcast.CoordGmsImpl`, `pbcast.Leaver` | 3 | `DONT_BLOCK` |
| `UNICAST3` | 92 | `NO_FC` and `DONT_BLOCK` flags ported; site and multicast destinations (rows above); counters, accessors |
| `Discovery`, `PingData` | 27 | Response list, `return_entire_cache`, `max_rank_to_reply`, overwrite, `send_cache_on_join` ported; accessors |
| `TCPPING` | 9 | Host list and `initial_hosts_file` ported; class path and warning (rows above) |
| `TP`, `TpHeader` | 57 | Header and wire ported, `rtt.enabled` answers, `TpHeader` kept; statistics, thread pools, executor, probe keys |
| `TransferQueueBundler`, `Bundler` | 13 | `DONT_BLOCK` and `drop_when_full` (ported); thread handling |
| `BasicTCP`, `blocks.cs.*` | 42 | `tcp_nodelay`, `FAIL`, timeout retry ported; locks; `receive` with a length (Java API); non-blocking queue |
| `FlowControl`, `MFC` | 26 | Defaults and the `DONT_BLOCK` drop ported; `DONT_BLOCK` on credits; counters, multicast addresses |
| `FD_SOCK2` | 9 | `DONT_BLOCK`; log text, visibility |
| `MERGE3`, `VERIFY_SUSPECT2` | 5 | `DONT_BLOCK` |
| `RED` | 9 | `weight_factor` 1 and `DONT_BLOCK` passing ported |
| `JChannel` | 16 | `setName` ported; executor send, deprecations |
| `BaseMessage`, `Message`, `util.Headers`, `util.MessageBatch`, `FragmentedMessage` | 39 | Wire and batch mode ported; Java API and refactoring |
| `Membership`, `util.SeqnoList`, `util.Table`, `stack.IpAddress` | 19 | `nextCoord` ported; `toString`, Java API, a `null` visitor |
| `util.Util` | 41 | Duration suffixes, host list, comment stripping and variable substitution ported; Java API, class loaders, interface cache |
| `conf.PropertyConverters`, `conf.ProtocolConfiguration` | 20 | Durations and substitution ported |
| `util.RTT`, `util.TLS` | 10 | Rows above |
| `util.SubmitToThreadPool`, `util.Average`, `util.ByteArrayDataInputStream` | 8 | Statistics and Java API |
| `stack.Protocol`, `stack.ProtocolStack`, `Event`, `Address`, `Global`, `Receiver`, `blocks.RequestCorrelator`, `blocks.MessageDispatcher`, `blocks.Request` | 32 | Java API and `RELAY` events; `blocks` is not ported |
| `protocols.FILE_PING`, `JDBC_PING2`, `LOCAL_PING` | 3 | `JDBC_PING2` is new in 5.3 and ported; in the other two, no change of behaviour beyond the response list |

Classes the crate does not port: `relay.*`, `jmx.*`, `demos.*`, the other bundlers, `FORK`, `FLUSH`, `STATE_TRANSFER`,
`RSVP`, `UDP`, `ASYM_ENCRYPT`, `VERIFY_SUSPECT`, `JDBC_PING`, `TCPGOSSIP`, `CLEAR_FLAGS`, `SERIALIZE`, `STATS`,
`MsgStats`, `RATE`, `RATE_LIMITER2`, `DROP`, `BARRIER`, `SSL_KEY_EXCHANGE`, `Frag3Header`, `Fragmentation`, `Locking`,
`GossipRouter`, `BatchMessage`, the RPC requests of `blocks`, `BaseBundler` (its one change on the wire, every header
of a bundled message, is in the upgrade guide), `ThreadPool`, `AverageMinMax`, and `SslContextFactory`, the reloading
key and trust managers and `FileWatcher` (the `TLS` row above), with the rest of the diagnostics and utility classes no
ported class needs.

## Differences found on the way, present before 5.3

- Each peer has a queue and a writer of its own ([Sending over `TCP`](stack-attributes.md#sending-over-tcp)). JGroups'
  bundler thread dials and writes for all of them in turn, and what is for the other members waits for the one that is
  slow. `bundler.max_size` bounds a frame; JGroups' bounds what it has gathered for all destinations.
- A full queue makes the sender wait, unless the message is marked `DONT_BLOCK` or `bundler.drop_when_full` is set.
  JGroups drops by default. What the crate's own protocols send while receiving is marked `DONT_BLOCK`, the few
  messages JGroups leaves unmarked too, so the receiving side never waits for a peer.
- A connection that has not said who it is is dropped after `peer_addr_read_timeout` (1 s) for the TLS handshake and
  for the address each as a whole; Java bounds each read.
- No TLS session is resumed, so the peer's certificate is checked on every connection. JSSE resumes TLS 1.3 sessions,
  and a resumed one is accepted though its certificate has expired since the full handshake (seen on JDK 17, 21 and
  25, in either role).
- A refused inbound connection is a `JGRP000006` warning through the `log` crate, one of a peer address in 60 s and 64
  addresses at most in that time, and a trace record when the peer only closed; Java warns of each. `TCP`'s
  `log_accept_error="false"` does not silence it; the application's logger can.
- `FD_SOCK2` bounds what its server takes from strangers, where Java has no bound: a new connection has 10 s to say who
  it is and 10 s more to carry its first frame, and with 1024 connections open no other is accepted. A member's own
  dials are not counted against it, so it watches its neighbour all the same. A connection that was used once stays open
  however long it is silent, as in JGroups: a peer that is well has nothing to say for hours. So someone who can reach
  the port can hold 1024 connections by sending a frame over each, and then no new neighbour can connect to watch this
  member. Keep the port (`offset`, by default 100 above the transport's) inside the cluster's network.
- A message of another cluster is not dropped by the transport; Java's `TP` drops it.
- The TCP transport's dial lock is per peer, where Java's is one for the server, and the handshake and the
  acknowledgement are waited for 10 s at most on the dialling side, where Java has no bound.

## The same as JGroups, worth knowing

With the default `TCP.sock_conn_timeout` of 2 s, members of JGroups can stop hearing each other for many seconds after
another member is killed, long enough to suspect one another: the bundler thread is connecting to the dead one. What it
holds back are heartbeats, and then the answer to `VERIFY_SUSPECT2`, so a healthy member can end up alone in its view.

The silence grows with each time a member is killed and started again at the same address. `UNICAST3` keeps the
connection to a member that left for `conn_close_timeout` (240 s) and sends its last unacknowledged message again at
every `xmit_interval`; each such connection is a message of its own to the dead address, and costs the bundler thread
another `sock_conn_timeout`.

A `jgroups-rs` member keeps sending meanwhile, and two of them never lost each other, but it does not receive from a
JGroups member that stalls, and suspects it as another JGroups member would. Infinispan's stacks use 300 ms.
`upstream-tools/kill-survivors` measures it. The longest silence between the survivors, and how many of the 6 kills in a
row left one of them alone:

| Survivors | Settings | Silence, 1st to 6th kill | Alone |
|---|---|---|---|
| JGroups, JGroups | default | 6, 8, 12, 15, 15, 15 s | 3 |
| JGroups, JGroups | `TCP.sock_conn_timeout="300ms"` | 0.9, 1.2, 1.5, 2.1, 2.4, 2.4 s | 0 |
| JGroups, JGroups | `UNICAST3.conn_close_timeout="1s"` | 6, 6, 8, 6, 6, 6 s | 1 |
| `jgroups-rs`, JGroups | default | 6, 6, 8, 13, 13, 7 s | 2 |
| JGroups, `jgroups-rs` | default | 4, 6, 11, 11, 9, 11 s | 4 |
| `jgroups-rs`, `jgroups-rs` | default | 0.2 s each time | 0 |

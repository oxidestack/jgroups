# Behaviour of JGroups 5.3 in the ported classes

Every change of behaviour between `jgroups-5.2.28.Final` and `jgroups-5.3.16.Final` in a class the crate ports, from
`git diff -w jgroups-5.2.28.Final jgroups-5.3.16.Final -- src/org/jgroups` in `upstream/`, and where the crate stands.
Flow control, `FILE_PING` and `JDBC_PING2` are not covered here. `RELAY` and JMX are outside the port. The wire format's
changes are in the [upgrade guide](guide/upgrading.md). Java sources are named by class; paths in the crate are under
`src/`.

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
| `DONT_BLOCK` on acks, retransmissions and requests for the first seqno; on the verification messages; on `INFO` and `VIEW_RSP`; on `FD_SOCK2`'s `UNSUSPECT` | `UNICAST3`, `VERIFY_SUSPECT2`, `MERGE3`, `FD_SOCK2` | `protocols/` |

`tests/behaviour_5_3_test.rs` holds the first, the last, the time attributes and the hosts to tables recorded from the
jar.

## Not ported

| Change in JGroups | Java | Why |
|---|---|---|
| The transient flag `DONT_BLOCK` honoured by the bundler, and set on the control messages of the other protocols | `Message`, `TransferQueueBundler`, `GMS`, `NAKACK2`, `STABLE` | Never on the wire, and the crate has no bundler queue to block on |
| A round-trip-time request is answered when `rtt.enabled` is set (default off) | `TP`, `RTT` | The measuring is not ported; by default both ignore it |
| `UNICAST3` also treats any multicast destination, not only none, as not its own | `UNICAST3` | Differs only for site addresses, which are `RELAY`'s |
| `UNICAST3` keeps connections of the local site's members and closes others apart | `UNICAST3` | `RELAY` only |
| `MBR_UNREACHABLE`, `IS_LOCAL`, `IS_LOCAL_SITEMASTER` events | `Event`, `RequestCorrelator` | Raised by `RELAY` only |
| `tcp_nodelay` defaults to false; a rejected connection is closed without a `FAIL` answer | `BasicTCP`, `BaseServer`, `TcpConnection`, `TcpServer` | Not yet: the crate's TCP transport keeps 5.2's |
| `JChannel.setName` on a connected channel is ignored | `JChannel` | Not yet |
| `send_cache_on_join` through an accessor; `Responses` gains `add(Responses)`, `clear`, `done` | `Discovery`, `Responses` | API of the Java classes; the attribute itself is read |
| `putHeaderIfAbsent`, `clearHeaders`, `writeList` helpers, `printHostAddress`, `nextCoord` | `Message`, `Membership`, `IpAddress` | Java API, no behaviour of a member |
| Lock and concurrency refactoring, `LongAdder` counters, `toString`, `findProtocol` | `GMS`, `STABLE`, `Table`, `SeqnoList`, `Protocol`, `ProtocolStack` | Internal or monitoring |

## Differences found on the way, present before 5.3

- A multicast to a member whose connection is being made waits in a queue of that member's own; JGroups' bundler
  thread makes the connection itself, and what is for the other members waits for it.
- `TCPPING` resolves a host to every address of it; Java keeps the family of the bind address.
- A heartbeat of `FD_ALL3` goes to each member as a unicast message; Java multicasts it.
- The TCP transport's dial lock is per peer, where Java's is one for the server, and the handshake and the
  acknowledgement are waited for 10 s at most on the dialling side, where Java has no bound.

## The same as JGroups, worth knowing

With the default `TCP.sock_conn_timeout` of 2 s, members of JGroups can stop hearing each other for many seconds after
another member is killed, long enough to suspect one another: the bundler thread is connecting to the dead one. A
`jgroups-rs` member keeps sending meanwhile, but does not receive from a JGroups member that stalls. Infinispan's
stacks use 300 ms. `upstream-tools/kill-survivors` measures it.

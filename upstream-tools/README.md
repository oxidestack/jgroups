# upstream-tools

Small standalone tools that call the *real* upstream library to produce test fixtures for
`jgroups-rs`, kept out of `src/` because they aren't part of the crate and out of `upstream/`
because that submodule is upstream's own pinned source, read-only (see the repo README).

## vector-harness

Produces `tests/vectors/wire.vectors`: byte vectors for the wire codec (`src/wire/`), captured by
calling `ClassConfigurator` (protocol and magic ids, `ids.*` lines), `org.jgroups.util.Bits`, `Version`, `UUID`/`ExtendedUUID`/`IpAddress`, every in-scope
concrete `Header`, `Util.writeMessage`/`writeMessageList`, `Discovery.marshal`, `writeUTF` and `Bits.sizeUTF` of
strings beyond ASCII and an `IpAddress` with no host, on the **real**
`jgroups-5.3.16.Final` jar — not hand-derived. This is the primary reason `src/wire/`'s tests are
trustworthy: they assert against what upstream's own code actually emits, not against a
re-implementation's idea of what it should emit.

### Regenerating

```sh
cd upstream-tools/vector-harness
./regenerate.sh                              # writes ../../tests/vectors/wire.vectors
./regenerate.sh /path/to/other/output.vectors # or write elsewhere, e.g. to diff by hand
```

Requires Docker only: the script compiles and runs the harness in a pinned Maven container, which fetches
`org.jgroups:jgroups:5.3.16.Final` from Maven Central (the version `vector-harness/pom.xml` names) on every run.

To confirm the checked-in vectors still match:

```sh
./regenerate.sh /tmp/wire.vectors.check
cmp /tmp/wire.vectors.check ../../tests/vectors/wire.vectors && echo "byte-identical"
```

### If the pinned JGroups version ever changes

Move `vector-harness/pom.xml`'s `<version>` to match `upstream/`, rerun `regenerate.sh` and `capture/capture.sh`, and
change `src/wire/` until the tests pass against the new vectors, which are the source of truth. Until a file is ported,
the `upstream/` line numbers its comments cite are those of the version it was ported from.

### Why a separate Maven project instead of building against `upstream/`

`upstream/` is JGroups' own source tree (Ant/Maven build scripts included for reference, per its
license), but building it standalone pulls in its full dependency set (logging frameworks, a JMX
bridge, etc.) for no benefit here — all this harness needs is the classes at runtime. Depending on
the published jar from Maven Central is simpler and just as faithful: it's the same
jgroups-5.3.16.Final bytecode either way.

## mfc-probe

Produces `tests/vectors/mfc.vectors`: how far `MFC` of the real JGroups lets a sender get, alone, with a member that
returns credits and with one that does not, on `SHARED_LOOPBACK` and `TCP`. `tests/mfc_self_credit_test.rs` runs the same
scenarios in `jgroups-rs`.

```sh
cd upstream-tools/mfc-probe
./regenerate.sh      # requires Docker only; the JGroups version is the one vector-harness/pom.xml names
```

## fc-probe

Produces `tests/vectors/flow_control.vectors`: when `UFC` and `MFC` of the real JGroups give credits back, for a receiver
that blocks, throws or sends from its callback, a protocol above flow control that consumes, a channel that closes and a
member that leaves, and the two protocols' defaults. `tests/flow_control_test.rs` runs the same scenarios in
`jgroups-rs`.

```sh
cd upstream-tools/fc-probe
./regenerate.sh      # requires Docker only
```

## vector-harness/capture

Produces `tests/vectors/mixed_cluster_frames.vectors`: frames captured off the wire of two-node clusters over TCP, a pair
of `jgroups-5.3.16.Final` nodes and then one of them with a `jgroups-rs` node (`rs-node/`), in both join orders.

```sh
cd upstream-tools/vector-harness/capture
./capture.sh            # requires Docker and python3
```

The run fails unless every node received the other's multicasts, fragmented message and unicast. Addresses, ports and
UUIDs differ from run to run, so this file is re-recorded as a whole and never compared byte for byte.

## tls-join

A run, not a fixture: a `jgroups-rs` node and a `jgroups-5.3.16.Final` node over mTLS, the Java one with the socket
factory Keycloak 26.5.3 builds. With certificates of one CA they join in either order; with a certificate of another CA
they refuse each other in either order. Keys and certificates are made on every run.

```sh
upstream-tools/tls-join/run.sh               # requires Docker
```

## fd-sock2-join

Three members of one cluster, jgroups-rs and JGroups 5.3.16.Final mixed, with `FD_SOCK2`; one is killed and the others
must drop it long before `FD_ALL3` could. With the transport in the clear and over mTLS, the Java nodes' socket factory
being the one Keycloak 26.5.3 builds. `FD_SOCK2`'s own sockets are plain in both: `NioServer` asks the factory for
channels, which `DefaultSocketFactory` does not override. Prints how long each removal took from the moment the
container ended, and checks that without `FD_SOCK2` nothing is removed. `CASES` picks who is what and who dies.

```sh
RUNS=5 upstream-tools/fd-sock2-join/run.sh    # requires Docker
```

## jdbc-ping-join

A run, not a fixture: a `jgroups-rs` node and a `jgroups-5.3.16.Final` node discover each other through one
PostgreSQL table, on upstream's `conf/jdbc-pg.xml`. Both join orders, the rows each side writes and reads, a clean
leave, and a killed member on each side, coordinator or not.

```sh
upstream-tools/jdbc-ping-join/run.sh         # requires Docker and the upstream/ submodule
```

The `jgroups-rs` node (`rs-node/`) is also an example of an application's `PingTable` over `tokio-postgres`.

## tcp-join

A run, not a fixture, and CI's `interop` job: a `jgroups-rs` node and two `jgroups-5.3.16.Final` nodes on TCP/TCPPING
reach one view, exchange multicasts and unicasts between every pair, and reflect in every view a clean leave and a kill
of each implementation, as member and as coordinator. A node restarts at the address it had, which answers meanwhile;
`run.sh` says why.

```sh
upstream-tools/tcp-join/run.sh       # requires Docker only
```

## discovery-join

A run, not a fixture: a `jgroups-rs` node and `jgroups-5.3.16.Final` nodes. With `DNS_PING` on the DNS server of a
container network they reach one view and exchange messages in both start orders and when started at the same moment.
With `TCPPING`, a member asks for the physical address of one it knows only from the view, and reaches it; and two members that ask the coordinator alone are told of each other by it. Uses
`tcp-join`'s two node programs.

```sh
upstream-tools/discovery-join/run.sh          # requires Docker only
```

## behaviour-probe

Produces `tests/vectors/behaviour.vectors` from the real JGroups: the flags each protocol puts on its messages, the
milliseconds time attributes with a unit suffix are read as, and the addresses `TCPPING`'s `initial_hosts` name.
`tests/behaviour_5_3_test.rs` holds `jgroups-rs` to them.

```sh
upstream-tools/behaviour-probe/regenerate.sh   # requires Docker only
```

## attribute-probe

Produces `tests/vectors/attributes.vectors` from the real JGroups: what `UNICAST3` sends, and when, for values of
`ack_threshold`, `xmits_enabled`, `sync_min_interval` and `max_retransmit_time`, and what `VERIFY_SUSPECT2` sends for values
of `num_msgs` and `use_mcast_rsps`. The tests of `src/protocols/unicast3.rs` and `verify_suspect2.rs` read it.

```sh
upstream-tools/attribute-probe/regenerate.sh   # requires Docker only
```

## frag4-probe and red-probe

Produce `tests/vectors/frag4.vectors` (what `FRAG4` of the real JGroups sends for a message and passes up again, byte for
byte) and `tests/vectors/red.vectors` (`RED`'s thresholds, averages and decisions for a sequence of queue sizes). The
tests of `src/protocols/frag4.rs` and `red.rs` read them.

```sh
upstream-tools/frag4-probe/regenerate.sh      # requires Docker only
upstream-tools/red-probe/regenerate.sh
```

## frag4-join

A run, not a fixture: a `jgroups-rs` node and a `jgroups-5.3.16.Final` node in one cluster over `TCP` with `RED` and
`FRAG4`, sending each other large messages and objects, in both join orders, once with a `RED` that drops.

```sh
upstream-tools/frag4-join/run.sh              # requires Docker
```

## kill-survivors

A run, not a fixture: three nodes of `jgroups-rs` and `jgroups-5.3.16.Final` over `TCP` with JGroups' own
`sock_conn_timeout` of 2 s; the third is killed again and again, and the longest silence between the two others is
measured. `CASES`, `KILLS`, `SOCK_CONN_TIMEOUT`, `CONN_CLOSE_TIMEOUT` and `MAX_GAP` change the run.

A survivor left alone in its view fails the run, unless both are JGroups or the silence before that view was a JGroups
member's own: its one sending thread was connecting to the dead one, and JGroups members lose each other the same way
([why](../docs/behaviour-5.3.md#the-same-as-jgroups-worth-knowing)). The JGroups node writes down when each write of its
transport begins and ends, and only that excuses the survivor: `gaps.py` says what has to be in the logs, and
`test_gaps.py`, part of `make tools-test`, tries it on made-up ones. The case of JGroups alone, in the same run, says
how often JGroups loses its own.

```sh
upstream-tools/kill-survivors/run.sh          # requires Docker and python3
```

## stack-probe

Records what JGroups makes of a stack configuration: every attribute of the protocols this crate runs
(`src/conf/attributes.txt`), the value syntax, the effective attributes of a channel on `infinispan-tcp.xml` with system
properties and environment variables set, and what it refuses (`tests/vectors/stack.vectors`).

```sh
upstream-tools/stack-probe/regenerate.sh      # requires Docker only
```

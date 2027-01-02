# Upgrading

<!-- languages:begin -->
**English** · [Русский](../i18n/ru/guide/upgrading.md) · [中文](../i18n/zh/guide/upgrading.md) ·
[Español](../i18n/es/guide/upgrading.md)
<!-- languages:end -->

How to move a project from the jgroups release it depends on to a newer one. Find the section of every release newer
than yours, and apply them oldest first: going from 0.1.0 to a later release means the section of each release in
between, then the one of the release you want. A release with nothing to change says so. Then
[upgrade](#how-to-upgrade) to the newest release in one step: a release never needs an intermediate one first.

Each section lists what the release asks of your code or your cluster: under **Action required**, a change to make
before or with the upgrade; under **Deprecated**, something that still works and will stop in a later release; under
**Removed**, something that has stopped. The [changelog](https://github.com/oxidestack/jgroups/blob/main/CHANGELOG.md)
says everything else each release changed. Only releases have a section: a release candidate (`-rc.N`) is described on
its GitHub release, and what it changes is written here under the release that ships it.

The documentation of the release you use is on this site too: the version picker at the top of each page switches
between releases, and a page of an older release links the same page in the latest.

## How to upgrade

The versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0, a new minor version
(0.1 to 0.2) may change the API; a new patch version (0.1.0 to 0.1.1) does not.

1. Read the sections below for every release newer than yours, and make their changes to your code and your stack
   configurations.
2. Change the version in your `Cargo.toml` (`jgroups = "0.2"`), or run `cargo update -p jgroups` for a patch release.
3. Run `cargo build` and your tests. A change listed under **Action required** that the compiler can catch shows up
   here; the others are behaviour, and the section says how to check for them.
4. A cluster is upgraded one node at a time. Every release speaks the wire format of the JGroups version it ports, so
   its nodes and those of the release before it, and Java nodes of that JGroups version, form one cluster. A release
   that ports a different JGroups version says so under **Action required**, with what that means for a mixed cluster.

## Upgrading to 0.2.0

Not released yet; this section grows with the port. `0.2.x` ports JGroups 5.3.16.Final, `0.1.x` JGroups 5.2.28.Final.

### Action required

The wire format of JGroups 5.3 is not compatible with 5.2's: `0.2.0` speaks it, so a cluster cannot be upgraded one
node at a time. Stop every node, Java nodes included, then start them all on JGroups 5.3 or `0.2.x`.

A stack configuration is read as JGroups reads it, so some that started before are refused or read differently:

- An attribute JGroups does not have, a value it cannot convert and any `tls.*` setting of `TCP` but
  `tls.enabled="false"` are errors now.
- `${name}` without a value or a default removes the attribute instead of staying as text, and
  `conf::vars::substitute_variable` returns an `Option`.
- `TCP`'s `send_buf_size`, `recv_buf_size` and `linger` are applied, and `SocketOptions` carries them to a socket factory.
- `jgroups.bind_addr`, `jgroups.bind_port`, `jgroups.external_addr` and `jgroups.external_port` in the environment
  now override the transport's attributes, as in JGroups.
- `DNS_PING` asks the server `dns_address` names, where the attribute was accepted and ignored.
  `dns_record_type="SRV"` and `probe_transport_ports`, refused or ignored before, work as in JGroups.
- `FdSock2Config` has two new fields, `external_addr` and `external_port`; build it with `..Default::default()`.
- `TCP` without `bind_addr` listens on a non-loopback address of the host, as JGroups does, where it listened on
  `127.0.0.1`. The transport's port, and `FD_SOCK2`'s, are now reachable from the network: check your firewall, or
  set `bind_addr="127.0.0.1"` to keep a node local. A host with several such addresses should name one. `TcpConfig`
  read from a configuration has the same default.
- `FD_SOCK2` without a `bind_addr` of its own listens on every address of the host, as JGroups does, whatever `TCP` is
  bound to. To keep it off the network give `FD_SOCK2` a `bind_addr`, or set `jgroups.bind_addr`, which both read.
- `java.net.preferIPv4Stack=true` and `java.net.preferIPv6Addresses=true`, given as properties of the stack or in the
  environment, now decide the address family as in JGroups: a `bind_addr` of `TCP` or `FD_SOCK2` of the other family
  is ignored. Without them a host name with both kinds of address gives its IPv4 address.

Code that uses the wire module or the discovery types changes with it:

- `TpHeader` has two new fields, `flag` and `index`; build it with `TpHeader::new`.
- `write_message_list` and `Message::write_to_no_addrs` no longer take a header to leave out: every message of a bundle
  carries all its headers.
- A discovery message carries a list: `PingData::write_streamable` and `read_streamable` give way to
  `discovery::marshal` and `discovery::unmarshal`, and `DiscoveryEvent`'s variants hold a `Vec<PingData>`.
- `HeaderValue` has two new variants: `Application`, for headers an application registers, and `FdSock2`.
- `HeaderValue::Gms`, `Merge`, `Stable` and `Verify` hold a `Box` of their header, and `NakAckHeader2::sender` is an
  `Option<Box<Address>>`: wrap what you build in `Box::new`. Reading their fields is unchanged.
- `Address` has a new variant, `IpAddressNoHost`, an `IpAddress` with a port and no host: an exhaustive `match` on
  `Address` needs an arm for it.
- `JChannel::local_address` and `physical_address`, and `ProtocolContext::local_address`, return an `Address` instead
  of a `&Address`: a reconnect gives the channel a new one. Write `&channel.local_address()` where a reference is
  wanted, and drop a `.clone()`.

A channel that connects again keeps what was set, as in JGroups:

- A protocol of your own stays in the stack over a `disconnect` and a `connect`, and the same instance is started
  again; before, one configured in the stack was made anew and one inserted at run time was gone. One that keeps state
  for a single connection clears it in `stop`. So is a protocol of your own that extends a ported one, and `FILE_PING`
  and `JDBC_PING2`: what was set on them stays.
- The settings of `discard()` stay.
- `send` is accepted while the channel connects.

Close a channel with `close`. One that is dropped without it is stopped: its tasks end and its sockets close, and the
other members see it as they see a member that crashed. `drop` cannot wait, so all this happens after it returns.

`send_message` returns an error on a channel that is not connected or connecting, as `send` does, where it returned
`Ok`. Both say "channel is disconnected" or "channel is closed" instead of "channel is not connected".

Behaviour changes with JGroups 5.3 ([the list](https://github.com/oxidestack/jgroups/blob/v5.3/docs/behaviour-5.3.md)):

- `MessageBatch::mode` is an `Option<Mode>`, set once, and `Mode::Mixed` is gone.
- `TcpPingConfig` and `DnsPingConfig` have new fields; build them with `..Default::default()`.
  `parse_comma_delimited_hosts` takes the default port as its second argument.
- Attributes that were accepted and ignored now act: `TCP`'s `max_length` and `log_accept_error`, `FD_SOCK2`'s
  `linger`, `stagger_timeout`, `discovery_rsp_expiry_time` and `max_members_in_discovery_request` of the discovery
  protocols, and `NAKACK2`'s `xmit_from_random_member` and `discard_delivered_msgs`. Check the values in your stack
  configurations. `FilePingConfig`, `FdSock2Config` and `Nakack2Config` have new fields; build them with
  `..Default::default()`.
- `TCP` sends through a queue for each peer. `send` returns once the message is queued, waits while the queue of a peer
  is full, and does not fail because a write did: the message is retransmitted. `bundler_type`, `bundler.capacity`,
  `bundler.max_size`, `bundler.drop_when_full`, `non_blocking_sends` and `max_send_queue`, ignored before, now act; the
  values of JGroups' defaults change nothing, except that `bundler.drop_when_full="true"` drops instead of waiting.
- Time attributes with a unit suffix (`2s`, `1m`) now take effect; before, they were ignored and the default was kept.
  So does `STABLE`'s `max_bytes` with `k`, `m` or `g`. Check the values in your stack configurations.
- `NAKACK2.max_xmit_req_size` defaults to 1024.
- `TCP.tcp_nodelay` defaults to false, as in JGroups 5.3; `TcpConfig::default` has it too. Set `tcp_nodelay="true"` to
  keep the 5.2 behaviour.
- `set_name` on a connected channel does nothing.
- A connection that has not sent its address within `peer_addr_read_timeout` (1 s) is closed.
- `MFC` drops a multicast marked `DONT_BLOCK` when it has no credits for it, where it waited before.

The protocol stack is open to an application's protocols, and its types changed for that:

- `stack::Protocol` replaces `AsyncProtocol` and the unused synchronous trait. It has no `name`: the name is given to
  `ProtocolClass`, which puts the protocol in a stack.
- `channel.insert_protocol_below("GMS", Box::new(p))` becomes
  `channel.stack().insert(ProtocolClass::instance("NAME", Arc::new(p)), Position::Below, "GMS")`.
- `build_stack`, `BuiltStack`, `AsyncProtocolStack` and `DiscoveryProtocol` are no longer public; build a channel from a
  `ProtocolStack` with `JChannel::builder`.
- `TcpPing` and `DnsPing` take any `Transport`; `DnsPing::new` and `with_resolver` also take the bind port and the port
  range.
- A protocol JGroups does not know fails with JGroups's own message, `JGRP000002: unable to load protocol ...`.

### Deprecated

Nothing.

### Removed

Interoperation with JGroups 5.2 nodes; stay on `0.1.x` for them.

## Upgrading to 0.1.0

The first release of jgroups: a port of JGroups 5.2.28.Final's channel, membership, failure detection, reliable
delivery and TCP transport, interoperating with Java nodes of that version on the wire. There is nothing to upgrade
from.

### Action required

Nothing.

### Deprecated

Nothing.

### Removed

Nothing.

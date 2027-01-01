# Changelog

<!-- markdownlint-configure-file { "MD013": false, "MD024": { "siblings_only": true } } -->

All notable changes to jgroups, newest release first. The layout is
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/)'s, with sections for the crate's users: Action
required, Features, Bug fixes, Performance and Other changes. The versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

The changes since the last release are the release notes of the commits after its tag; a release gathers them into
its section below.

This branch opens the `0.2.x` line, the port of JGroups 5.3.16.Final, in progress: the pinned sources are at 5.3.16.Final
and the code speaks 5.3.16.Final's wire format. `0.1.x` stays the port of 5.2.28.Final, released from the `main`
branch until `0.2.0` is ready ([README](README.md#version-lines)).

### Action required

- `TCP` without `bind_addr` listens on a non-loopback address of the host, as JGroups does, where it listened on
  `127.0.0.1`: the transport's port, and `FD_SOCK2`'s, are now reachable from the network. Set
  `bind_addr="127.0.0.1"` to keep a node local
  ([upgrade guide](docs/guide/upgrading.md#upgrading-to-020)).
- `FD_SOCK2` without a `bind_addr` of its own listens on every address of the host, as JGroups does, whatever `TCP` is
  bound to. Give it a `bind_addr`, or set `jgroups.bind_addr`, to keep it off the network.

### Bug fixes

- Under `java.net.preferIPv4Stack` an IPv6 `bind_addr` of `TCP` or `FD_SOCK2` is ignored, and under
  `java.net.preferIPv6Addresses` an IPv4 one; a `FD_SOCK2` `bind_addr` of the other family than the transport's is
  ignored too, as in JGroups.
- A host name with both kinds of address in `bind_addr` gives its IPv4 address, and `DNS_PING` asks the addresses of
  the transport's family alone.
- `num_discovery_runs` repeats the discovery of a join alone, not that of `MERGE3`.
- `TCPPING` and `DNS_PING` take the address family from `bind_addr`, not from `external_addr`.
- The discovery of `MERGE3` is no longer sent as an initial one, so `max_rank_to_reply` does not silence members it
  asks.

## [0.1.0] - 2026-11-19

The first release, published to crates.io from the commit tagged `v0.1.0`. It has no earlier version to upgrade from.

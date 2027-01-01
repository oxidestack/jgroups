# jgroups

<!-- languages:begin -->
**English** · [Русский](README.ru.md) · [中文](README.zh-CN.md) · [Español](README.es.md)
<!-- languages:end -->

An unofficial Rust port of [JGroups](https://github.com/belaban/JGroups) 5.3.16.Final, the Java toolkit for reliable
cluster communication: channels, group membership (GMS), failure detection, message reliability and the TCP
transport. It is not affiliated with or endorsed by the JGroups project, whose code is licensed under the Apache
License 2.0 and is pinned under `upstream/` for reference.

It is built to interoperate with JGroups on the wire: a Rust node and a Java node of the same version join one
cluster. [mock-server](https://github.com/oxidestack/mock-server) uses it for clustering.

Status: this is the `v5.3` branch, where the port of 5.3.16.Final is in progress and nothing is released yet. The
code here speaks the wire format of 5.3.16.Final, so it joins clusters of 5.3 nodes and not of 5.2 ones; behaviour
that 5.3 changed without changing the bytes is still 5.2.28.Final's. The released port of 5.2.28.Final is `0.1.x`, on
the `v5.2` and `main` branches.

## What it covers

Not everything in JGroups is ported: the scope is the protocols and the configuration of the stacks it was written
for, and within that scope a difference from JGroups's behaviour is a bug.

- **Transports**: `TCP`, and `SHARED_LOOPBACK`, an in-process transport for tests.
- **Discovery**: `TCPPING`, `DNS_PING` (A and SRV records, `dns_address`), `FILE_PING`, and `JDBC_PING2` over a table the application gives it access to.
- **Membership and failure detection**: `GMS`, `MERGE3`, `FD_SOCK2`, `FD_ALL3`, `VERIFY_SUSPECT2`.
- **Reliable delivery, flow control, fragmentation**: `NAKACK2`, `UNICAST3`, `STABLE`, `UFC`, `MFC`, `FRAG2`, `FRAG4`, `RED`.
- **Configuration**: the JGroups stack XML, with `${VAR:default}` substitution as JGroups does it.
- **TLS**: with the cargo feature `tls`, TLS 1.3 with client authentication on `TCP`'s sockets, over rustls. The
  application gives the certificates (`transport::tcp::tls`) and can replace them while the channel runs; a dialled
  peer's certificate must name the address dialled or a configured name. `TlsConfig::pinned` instead trusts exactly
  the certificates given, version 1 ones such as Keycloak's included, and checks no name; unlike Java it refuses one
  outside its validity and any other certificate its key signed. Unlike Java it resumes no TLS
  session, so the certificate is checked on every connection. The XML `tls.*` attributes are not ported. A refused
  inbound connection is logged through the `log` crate.
- **`FD_SOCK2`'s port is not covered by TLS**: with mTLS on, the failure-detection port stays unencrypted and
  unauthenticated, as in JGroups 5.3.16. Whoever reaches it learns the cluster's name and the member's id, and with
  forged connections can make the member suspect a live one; `VERIFY_SUSPECT2` asks that member over the transport
  before it is removed. Let only cluster members reach the port (by default the transport's port plus 100).

A configuration that names a protocol outside this list is refused with a message naming it. An application can add
protocols, discovery protocols and headers of its own: implement `stack::Protocol` and register it with
`stack::add_protocol`.

## Version lines

| Crate version | JGroups | Branch |
|---|---|---|
| `0.1.x` | 5.2.28.Final | `v5.2`; also `main` until `0.2.0` is released |
| `0.2.x` | 5.3.16.Final | `v5.3` |

A node of JGroups 5.3 refuses the frames of a 5.2 node, so the two ports are two release lines: before 1.0, Cargo treats
`0.1` and `0.2` as incompatible, and a `jgroups = "0.1"` requirement never picks up the 5.3 port. `main` stays on the
5.2 line, where `0.1.x` releases are tagged, until the 5.3 port is ready to release; `v5.3` is then merged into `main`
and `0.1.x` continues on `v5.2`. A project that depends on a checkout by path must keep that checkout on the line it
requires: a `v5.3` checkout does not satisfy `version = "0.1"`, so use a second clone or worktree for it.

## Install

The `0.1.x` line is on crates.io:

```toml
[dependencies]
jgroups = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

`0.2.0` is not published: to try this branch, depend on the repository,
`jgroups = { git = "https://github.com/oxidestack/jgroups", branch = "v5.3" }`. The crate needs
Rust 1.88 or later and runs on [Tokio](https://tokio.rs).

## Example

Two channels on the in-process transport join one cluster, and one sends the other a message:

```rust
use jgroups::channel::JChannel;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), jgroups::channel::ChannelError> {
    let config = r#"<config>
        <SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>
        <NAKACK2/><UNICAST3/><STABLE/><GMS print_local_addr="false"/>
    </config>"#;

    let a = JChannel::new(config).await?;
    let b = JChannel::new(config).await?;
    a.connect("demo").await?;
    b.connect("demo").await?;

    b.send(Some(a.local_address()), b"hello".to_vec()).await?;
    let (from, payload) = a.receive().await.expect("a message");
    println!("{from:?} sent {}", String::from_utf8_lossy(&payload));

    b.close().await;
    a.close().await;
    Ok(())
}
```

Over the network the stack names `TCP` and a discovery protocol instead, as any JGroups configuration does:
`<TCP bind_port="7800"/><TCPPING initial_hosts="10.0.0.1[7800],10.0.0.2[7800]"/>`.

## Documentation

- The guides, in English, Russian, Chinese and Spanish: <https://oxidestack.github.io/jgroups/>, with
  [upgrading](docs/guide/upgrading.md) between releases.
- The API documentation: on docs.rs once the crate is published; until then, `cargo doc --open`.
- What changed in each release: [CHANGELOG.md](CHANGELOG.md).

## Build and test

```sh
git submodule update --init upstream   # the pinned JGroups sources some tests read
cargo test
```

`make lint` runs clippy, `make deny` checks licences and advisories, `make public-check` is the publication gate and
`make site` builds the documentation site. [CONTRIBUTING.md](CONTRIBUTING.md) says how to contribute; commits are
signed off (DCO).

## Getting help

A question about how the crate works can go to [DeepWiki](https://deepwiki.com/oxidestack/jgroups) first: it answers
from this repository's code and documentation, and where it disagrees with the documentation, the documentation is
right. Questions it does not settle go to [Discussions](https://github.com/oxidestack/jgroups/discussions), bugs to
[issues](https://github.com/oxidestack/jgroups/issues).

## Licence

Code: Apache-2.0 ([LICENSE](LICENSE)). Documentation: CC-BY-4.0 ([LICENSE-docs](LICENSE-docs)). What the crate ports
is in [NOTICE](NOTICE).

# jgroups

<!-- languages:begin -->
[English](README.md) · [Русский](README.ru.md) · **中文** · [Español](README.es.md)
<!-- languages:end -->
<!-- translation of README.md: 9719bde12b9f -->

[JGroups](https://github.com/belaban/JGroups) 5.3.16.Final 的非官方 Rust 移植。JGroups 是用于可靠集群通信的 Java
工具包：通道、组成员管理（GMS）、故障检测、消息可靠性以及 TCP 传输。本项目与 JGroups 项目没有关联，也未获得其认可；JGroups
的代码采用 Apache License 2.0 许可，并固定在 `upstream/` 下以供参考。

它在线路协议层面与 JGroups 互通：同一版本的 Rust 节点和 Java 节点可以加入同一个集群。
[mock-server](https://github.com/oxidestack/mock-server) 用它实现集群功能。

状态：这是 `v5.3` 分支，5.3.16.Final 的移植正在这里进行，尚未发布任何版本。此处的代码使用 5.3.16.Final 的线路
格式，因此能加入 5.3 节点的集群，不能加入 5.2 节点的集群；5.3 中未改变字节格式的行为变化，目前仍按 5.2.28.Final
处理。已发布的 5.2.28.Final 移植是 `0.1.x`，位于 `v5.2` 和 `main` 分支。

## 涵盖范围

JGroups 并未全部移植：范围是本 crate 所针对的协议栈中的协议和配置，在此范围内，任何与 JGroups 行为不一致之处都是缺陷。

- **传输**：`TCP`，以及用于测试的进程内传输 `SHARED_LOOPBACK`。
- **发现（discovery）**：`TCPPING`、`DNS_PING`（A 和 SRV 记录、`dns_address`）、`FILE_PING`，以及由应用程序提供表访问的 `JDBC_PING2`。
- **成员管理与故障检测**：`GMS`、`MERGE3`、`FD_SOCK2`、`FD_ALL3`、`VERIFY_SUSPECT2`。
- **可靠投递、流量控制、分片**：`NAKACK2`、`UNICAST3`、`STABLE`、`UFC`、`MFC`、`FRAG2`、`FRAG4`、`RED`。
- **配置**：JGroups 协议栈 XML，并按 JGroups 的方式进行 `${VAR:default}` 替换。
- **TLS**：启用 cargo 特性 `tls` 后，`TCP` 的套接字使用基于 rustls 的 TLS 1.3，并要求客户端认证。证书由应用提供
  （`transport::tcp::tls`），可在通道运行时替换；被拨号节点的证书必须包含所拨地址或配置的名称。`TlsConfig::pinned` 则只信任
  给定的那些证书（包括 Keycloak 使用的版本 1 证书），不检查名称；与 Java 不同，它拒绝不在有效期内的证书，
  也拒绝由其密钥签发的任何其他证书。与 Java 不同，它不恢复任何 TLS 会话，因此每次连接都会检查证书。XML 中的
  `tls.*` 属性尚未移植。被拒绝的入站连接会通过 `log` crate 记录。
- **TLS 不覆盖 `FD_SOCK2` 的端口**：启用 mTLS 后，故障检测端口仍然不加密、不认证，与 JGroups 5.3.16 一致。能访问该端口的人
  可以得知集群名称和成员标识，并能用伪造的连接让该成员怀疑一个存活的成员；在移除之前，`VERIFY_SUSPECT2` 会通过传输层向对方
  确认。请只允许集群成员访问该端口（默认是传输端口加 100）。

如果配置中包含此列表之外的协议，会被拒绝，并给出指明该协议的消息。应用可以添加自己的协议、发现协议和消息头：实现 `stack::Protocol`，
并用 `stack::add_protocol` 注册。

## 版本线

| crate 版本 | JGroups | 分支 |
|---|---|---|
| `0.1.x` | 5.2.28.Final | `v5.2`；在 `0.2.0` 发布之前也是 `main` |
| `0.2.x` | 5.3.16.Final | `v5.3` |

JGroups 5.3 节点会拒绝 5.2 节点的帧，因此两个移植是两条发布线：在 1.0 之前，Cargo 认为 `0.1` 与 `0.2` 不兼容，
`jgroups = "0.1"` 的依赖要求永远不会选中 5.3 移植。在 5.3 移植可以发布之前，`main` 保持在 5.2 线上，`0.1.x`
的版本标签打在这里；之后 `v5.3` 合并进 `main`，`0.1.x` 在 `v5.2` 上继续。按路径依赖某个检出目录的项目，必须让该目录停留在它
要求的版本线上：处于 `v5.3` 的检出不满足 `version = "0.1"`，请为它另建一个克隆或 worktree。

## 安装

`0.1.x` 版本线已发布在 crates.io 上：

```toml
[dependencies]
jgroups = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

`0.2.0` 尚未发布：要试用本分支，请依赖仓库：
`jgroups = { git = "https://github.com/oxidestack/jgroups", branch = "v5.3" }`。该 crate 需要 Rust 1.88
或更高版本，运行在 [Tokio](https://tokio.rs) 之上。

## 示例

两个使用进程内传输的通道加入同一个集群，其中一个向另一个发送消息：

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

在网络上，协议栈则改为指定 `TCP` 和一个发现协议，与任何 JGroups 配置相同：
`<TCP bind_port="7800"/><TCPPING initial_hosts="10.0.0.1[7800],10.0.0.2[7800]"/>`。

## 文档

- 指南（英文、俄文、中文和西班牙文）：<https://oxidestack.github.io/jgroups/>，包括版本之间的
  [升级](docs/i18n/zh/guide/upgrading.md)。
- API 文档：crate 发布后位于 docs.rs；在此之前请使用 `cargo doc --open`。
- 每个版本的变更：[CHANGELOG.md](CHANGELOG.md)。

## 构建与测试

```sh
git submodule update --init upstream   # the pinned JGroups sources some tests read
cargo test
```

`make lint` 运行 clippy，`make deny` 检查许可证和安全公告，`make public-check` 是发布前的检查，`make site`
构建文档站点。如何参与贡献见 [CONTRIBUTING.md](CONTRIBUTING.md)；提交需要签署（DCO）。

## 获取帮助

关于本 crate 如何工作的问题，可以先问 [DeepWiki](https://deepwiki.com/oxidestack/jgroups)：它根据本仓库的代码和文档作答，
当它与文档不一致时，以文档为准。它解决不了的问题请到 [Discussions](https://github.com/oxidestack/jgroups/discussions)，
缺陷请提交到 [issues](https://github.com/oxidestack/jgroups/issues)。

## 许可证

代码：Apache-2.0（[LICENSE](LICENSE)）。文档：CC-BY-4.0（[LICENSE-docs](LICENSE-docs)）。本 crate 移植了哪些内容，见
[NOTICE](NOTICE)。

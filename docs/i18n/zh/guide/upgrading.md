# 升级

<!-- languages:begin -->
[English](../../../guide/upgrading.md) · [Русский](../../ru/guide/upgrading.md) · **中文** · [Español](../../es/guide/upgrading.md)
<!-- languages:end -->
<!-- translation of docs/guide/upgrading.md: f693cc22c2a5 -->

如何把项目从它所依赖的 jgroups 版本升级到更新的版本。找到比你当前版本新的每个版本的章节，并按从旧到新的顺序逐一应用：从
0.1.0 升级到更高版本，意味着要应用中间每个版本的章节，再应用目标版本的章节。无需任何改动的版本也会明确说明。然后一步
[升级](#如何升级)到最新版本：从来不需要先安装某个中间版本。

每个章节列出该版本对你的代码或集群的要求：**Action required** 下是需要在升级之前或同时进行的修改；**Deprecated**
下是目前仍然可用、但将在以后的版本中停止工作的内容；**Removed** 下是已经停止工作的内容。每个版本的其他所有变更见
[变更日志](https://github.com/oxidestack/jgroups/blob/main/CHANGELOG.md)。只有正式版本才有章节：候选版本（`-rc.N`）在其
GitHub release 页面上说明，它带来的变更写在发布它的正式版本的章节下。

你所使用版本的文档也在本站上：每页顶部的版本选择器可在各版本之间切换，旧版本的页面会链接到最新版本中的同一页面。

## 如何升级

版本号遵循[语义化版本](https://semver.org/lang/zh-CN/spec/v2.0.0.html)。在 1.0 之前，新的次版本（从 0.1 到 0.2）可能更改
API；新的修订版本（从 0.1.0 到 0.1.1）不会。

1. 阅读下面比你当前版本新的每个版本的章节，并对你的代码和协议栈配置做出相应修改。
2. 修改你的 `Cargo.toml` 中的版本（`jgroups = "0.2"`），或者对于修订版本，运行 `cargo update -p jgroups`。
3. 运行 `cargo build` 和你的测试。**Action required** 中编译器能够发现的修改会在这里暴露出来；其余的是行为上的变化，
   章节中会说明如何检查。
4. 集群逐个节点升级。每个版本都使用它所移植的 JGroups 版本的线路格式（wire format），因此它的节点、上一个版本的节点以及该
   JGroups 版本的 Java 节点可以组成同一个集群。移植了不同 JGroups 版本的发布会在 **Action required** 中说明，并解释这对混合集群意味着什么。

## 升级到 0.2.0

尚未发布；本节随移植进展而补充。`0.2.x` 移植 JGroups 5.3.16.Final，`0.1.x` 移植 JGroups 5.2.28.Final。

### Action required

JGroups 5.3 的线路格式与 5.2 不兼容：`0.2.0` 使用新格式，因此集群就无法逐个节点升级。请停止所有节点（包括 Java
节点），然后让它们全部以 JGroups 5.3 或 `0.2.x` 启动。

协议栈配置现在按 JGroups 的方式读取，因此以前能启动的某些配置会被拒绝或读出不同结果：

- JGroups 没有的属性、无法转换的值，以及 `TCP` 除 `tls.enabled="false"` 以外的任何 `tls.*` 设置现在都会报错。
- 没有值也没有默认值的 `${name}` 会删除该属性，而不再保留原文；`conf::vars::substitute_variable` 返回 `Option`。
- `TCP` 的 `send_buf_size`、`recv_buf_size` 和 `linger` 现在会生效，并由 `SocketOptions` 传给套接字工厂。
- 环境变量中的 `jgroups.bind_addr`、`jgroups.bind_port`、`jgroups.external_addr` 和 `jgroups.external_port`
  现在会像在 JGroups 中一样覆盖传输层属性。
- `DNS_PING` 现在向 `dns_address` 指定的服务器查询；此前该属性被接受但忽略。`dns_record_type="SRV"` 和
  `probe_transport_ports` 此前被拒绝或忽略，现在与 JGroups 一样生效。
- `FdSock2Config` 新增两个字段 `external_addr` 和 `external_port`；请用 `..Default::default()` 构造。
- 未设置 `bind_addr` 的 `TCP` 现在与 JGroups 一样监听主机的非回环地址，此前监听 `127.0.0.1`。传输层端口和
  `FD_SOCK2` 端口现在可从网络访问：请检查防火墙，或设置 `bind_addr="127.0.0.1"` 使节点仅限本机。主机有多个此类地址时请
  指定其一。从配置读取的 `TcpConfig` 默认值相同。
- 未设置自身 `bind_addr` 的 `FD_SOCK2` 现在与 JGroups 一样监听主机的所有地址，无论 `TCP` 绑定到哪个地址。若不想让它
  暴露在网络上，请给 `FD_SOCK2` 设置 `bind_addr`，或设置两者都会读取的 `jgroups.bind_addr`。
- 作为协议栈属性或环境变量给出的 `java.net.preferIPv4Stack=true` 和 `java.net.preferIPv6Addresses=true` 现在与
  JGroups 一样决定地址族：`TCP` 或 `FD_SOCK2` 中另一地址族的 `bind_addr` 会被忽略。两者都未设置时，同时具有两类地址的
  主机名取其 IPv4 地址。

使用 `wire` 模块或发现类型的代码需要随之修改：

- `TpHeader` 新增两个字段 `flag` 和 `index`；请用 `TpHeader::new` 构造。
- `write_message_list` 和 `Message::write_to_no_addrs` 不再接收要省略的头：批次中的每条消息都携带它的全部头。
- 发现消息携带一个列表：`PingData::write_streamable` 和 `read_streamable` 由 `discovery::marshal` 和
  `discovery::unmarshal` 取代，`DiscoveryEvent` 的各变体持有 `Vec<PingData>`。
- `HeaderValue` 新增两个变体：用于应用注册的消息头的 `Application`，以及 `FdSock2`。
- `HeaderValue::Gms`、`Merge`、`Stable` 和 `Verify` 现在以 `Box` 持有各自的消息头，`NakAckHeader2::sender` 的类型为
  `Option<Box<Address>>`：构造时请用 `Box::new` 包装。读取字段的方式不变。
- `Address` 新增变体 `IpAddressNoHost`，即只有端口、没有主机的 `IpAddress`：对 `Address` 做穷尽 `match` 的代码需要为它
  增加一个分支。
- `JChannel::local_address`、`physical_address` 和 `ProtocolContext::local_address` 返回 `Address` 而不是 `&Address`：
  重新连接会给通道一个新地址。需要引用的地方写 `&channel.local_address()`，并删去 `.clone()`。

再次连接的通道会像 JGroups 一样保留已有的设置：

- 应用自己的协议在 `disconnect` 和 `connect` 之后仍留在协议栈中，并重新启动同一个实例；此前，在协议栈中配置的协议会被
  重新创建，运行时插入的协议则会消失。保存单次连接状态的协议应在 `stop` 中清除它。应用中扩展了已移植协议的协议，以及 `FILE_PING` 和 `JDBC_PING2`，同样如此：在它们上面做过的设置会保留。
- `discard()` 的设置保留。
- 通道连接过程中即可调用 `send`。

请用 `close` 关闭通道。未经关闭就被 drop 的通道会被停止：它的任务结束、套接字关闭，其他成员把它视为崩溃的成员。
`drop` 无法等待，因此这一切发生在它返回之后。

对未连接且不在连接中的通道调用 `send_message`，现在与 `send` 一样返回错误，此前返回 `Ok`。两者的错误信息是
“channel is disconnected”或“channel is closed”，不再是“channel is not connected”。

JGroups 5.3 带来的行为变化（[清单](https://github.com/oxidestack/jgroups/blob/v5.3/docs/behaviour-5.3.md)）：

- `MessageBatch::mode` 改为 `Option<Mode>`，只设置一次；`Mode::Mixed` 已删除。
- `TcpPingConfig` 和 `DnsPingConfig` 新增字段；请用 `..Default::default()` 构造。
  `parse_comma_delimited_hosts` 的第二个参数是默认端口。
- 过去被接受但忽略的属性现在生效：`TCP` 的 `max_length` 和 `log_accept_error`，`FD_SOCK2` 的 `linger`，发现协议的
  `stagger_timeout`、`discovery_rsp_expiry_time` 和 `max_members_in_discovery_request`，以及 `NAKACK2` 的
  `xmit_from_random_member` 和 `discard_delivered_msgs`。请检查协议栈配置中的取值。`FilePingConfig`、`FdSock2Config`
  和 `Nakack2Config` 新增字段；请用 `..Default::default()` 构造。
- `TCP` 为每个对端使用单独的发送队列。消息入队后 `send` 即返回；对端队列已满时会等待；写入失败不再使 `send` 出错，消息会
  重传。`bundler_type`、`bundler.capacity`、`bundler.max_size`、`bundler.drop_when_full`、`non_blocking_sends` 和
  `max_send_queue` 过去被忽略，现在生效；JGroups 的默认值不会改变行为，但 `bundler.drop_when_full="true"` 会丢弃消息而不是等待。
- 带单位后缀的时间属性（`2s`、`1m`）现在生效；此前它们被忽略并保留默认值。`STABLE` 带 `k`、`m`、`g` 的 `max_bytes`
  同样如此。请检查协议栈配置中的取值。
- `NAKACK2.max_xmit_req_size` 默认为 1024。
- `TCP.tcp_nodelay` 默认为 false，与 JGroups 5.3 一致；`TcpConfig::default` 也是如此。若要保留 5.2 的行为，请设置
  `tcp_nodelay="true"`。
- 对已连接的 channel 调用 `set_name` 不再起作用。
- 在 `peer_addr_read_timeout`（1 秒）内未发送自身地址的连接会被关闭。
- 当没有足够的 credits 时，`MFC` 会丢弃带 `DONT_BLOCK` 标记的 multicast，而此前会等待。

协议栈现在可以加入应用自己的协议，相关类型随之改变：

- `stack::Protocol` 取代 `AsyncProtocol` 和未被使用的同步 trait。它没有 `name`：名称交给 `ProtocolClass`，由它把协议放入协议栈。
- `channel.insert_protocol_below("GMS", Box::new(p))` 改为
  `channel.stack().insert(ProtocolClass::instance("NAME", Arc::new(p)), Position::Below, "GMS")`。
- `build_stack`、`BuiltStack`、`AsyncProtocolStack` 和 `DiscoveryProtocol` 不再公开；请用 `JChannel::builder` 从
  `ProtocolStack` 构建通道。
- `TcpPing` 和 `DnsPing` 接受任意 `Transport`；`DnsPing::new` 和 `with_resolver` 还需要绑定端口和端口范围。
- JGroups 不认识的协议会以 JGroups 自己的消息失败：`JGRP000002: unable to load protocol ...`。

### Deprecated

无。

### Removed

与 JGroups 5.2 节点的互通；如需要，请继续使用 `0.1.x`。

## 升级到 0.1.0

jgroups 的首个版本：移植了 JGroups 5.2.28.Final 的通道、组成员管理、故障检测、可靠投递和 TCP 传输，并在线路协议层面与该版本的
Java 节点互通。没有可以升级的旧版本。

### Action required

无。

### Deprecated

无。

### Removed

无。

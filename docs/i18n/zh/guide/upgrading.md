# 升级

<!-- languages:begin -->
[English](../../../guide/upgrading.md) · [Русский](../../ru/guide/upgrading.md) · **中文** · [Español](../../es/guide/upgrading.md)
<!-- languages:end -->
<!-- translation of docs/guide/upgrading.md: 163ef94d1110 -->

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

## 升级到 0.1.1

包含修复，并且在途消息很多时 `UNICAST3` 更快。0.1.0 节点和 0.1.1 节点使用相同的线路格式（wire format）。发生变化的行为列在[更新日志](https://github.com/oxidestack/jgroups/blob/main/CHANGELOG.md)中：组播消息发给视图
（view）中的成员，并且 `TCPPING` 的 `send_cache_on_join` 默认开启。

### Action required

无。

### Deprecated

无。

### Removed

无。

## 升级到 0.1.0

jgroups 的首个版本：移植了 JGroups 5.2.28.Final 的通道、组成员管理、故障检测、可靠投递和 TCP 传输，并在线路协议层面与该版本的
Java 节点互通。没有可以升级的旧版本。

### Action required

无。

### Deprecated

无。

### Removed

无。

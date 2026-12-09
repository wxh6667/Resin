# Research: 大规模存活探测与代理池健康检查的成熟开源做法

- **Query**: 126 万节点代理池的存活扫描，短超时多轮 vs 长超时单轮、分阶段预筛、调度、Linux 瓶颈与可移植到 Go 连接式探测的参数
- **Scope**: external（zmap / masscan / naabu / lzr / 代理池项目）+ 少量内部事实（PRD/design 中的本地数字）
- **Date**: 2026-12-06
- **检索约束**: `gh` 检索；repo 搜索 3 次、issue 搜索 3 次；深读 6 个仓库（zmap、masscan、naabu、lzr、proxy-scraper-checker、proxy_pool），其余仅读 README/配置。Stars 为 2026-12-06 查询值。

## 0. 结论摘要

1. **单轮短超时是主流，且有量化依据。** ZMap 论文实测：99% 的 SYN-ACK 在约 1 秒内返回，99.9% 在 8.16 秒内返回；默认只发 1 个探测、扫描结束后固定等 8 秒收尾，单探测覆盖率约 98%。同一批 100 万主机上，ZMap 1 探测覆盖率 0.987、2 探测 1.000；Nmap 1 探测只有 0.814。也就是说，**1 秒级超时能拿到约 99% 的“最终会响应”的节点，剩下约 1% 用第二轮补**，不必为每个节点等 5–8 秒。
2. **代理池项目普遍不单独做“廉价存活预筛”。** 它们把 `connect_timeout` 直接当预筛：monosans/proxy-scraper-checker 默认连接 5s、整次检查 10s、512 并发、**明确不重试**；jhao104/proxy_pool 每 2 分钟用 10s 超时、20 线程全量重检；xray-checker 每 300 秒用 30s 超时全量检查。lzr 是唯一把“TCP 握手 → 首包数据 → L7 指纹”逐层拆开、并用单包 ACK 快速剔除 40% 不真正说 TCP 的服务的项目。
3. **调度上找不到“死节点指数退避”的成熟实现。** 免费代理池的共同策略是**固定周期全量重扫 + 快速淘汰**：proxy_pool 2 分钟检查全部、首次失败即删（`MAX_FAIL_COUNT=0`）；monosans 每小时全量重建；xray-checker 300 秒全量。大规模扫描器（zmap/masscan）则是无状态全量扫，不做节点级退避。对 100 万级池子，可迁移的是“短超时 + 固定短周期 + 有界重试”，而不是节点级退避状态机。
4. **本地当前速率远未触及 Linux 瓶颈。** conntrack 默认 `nf_conntrack_tcp_timeout_syn_sent=120s`，在 26 万上限下，持续新建连接的理论上限约 2166 条/秒；临时端口默认 28232 个，5s 超时下并发连接上限约 5.6k/s。当前 6.5 节点/秒低两个数量级，瓶颈是 worker 数与超时，不是内核表。
5. **推荐排序**：先做“1.5–2s 粗筛 + 跨轮 5s 重试”（不引入 root）→ 再做“完整探测首 URL 失败即止” → 再把粗筛周期与完整探测解耦（新节点优先、未成功节点 12–24h 粗扫）→ 同时把 `EADDRNOTAVAIL/EMFILE/ENFILE/ENOBUFS` 识别为本地失败而非节点死亡 → 最后才考虑 raw/SYN 扫描。

## 1. 候选项目表

| 仓库 | Stars | 语言 | 许可证 | 匹配理由 |
|---|---:|---|---|---|
| [zmap/zmap](https://github.com/zmap/zmap) | 6506 | C | Apache-2.0 | 无状态单包扫描器；超时/cooldown/重试默认值、单探测召回率的论文一手数据 |
| [robertdavidgraham/masscan](https://github.com/robertdavidgraham/masscan) | 26208 | C | AGPL-3.0 | 用户态 TCP 栈；1 秒间隔重传、10 秒收尾等待；解释为何绕过内核 |
| [projectdiscovery/naabu](https://github.com/projectdiscovery/naabu) | 6430 | Go | MIT | Go 连接式/SYN 扫描的现成参数；fd 上限、临时端口耗尽识别 |
| [stanford-esrg/lzr](https://github.com/stanford-esrg/lzr) | 203 | Go | Apache-2.0 | TCP→首包→L7 逐层判定与快速失败；超时/重传默认值 |
| [monosans/proxy-scraper-checker](https://github.com/monosans/proxy-scraper-checker) | 1383 | Rust | MIT | 免费代理池检查器；512 并发、5s 连接、10s 总超时、不重试 |
| [monosans/proxy-list](https://github.com/monosans/proxy-list) | 1598 | — | MIT | 每小时全量重检并重建列表的调度样本 |
| [jhao104/proxy_pool](https://github.com/jhao104/proxy_pool) | 23811 | Python | MIT | 2 分钟检查、5 分钟抓取、20 线程、首次失败即删 |
| [kutovoys/xray-checker](https://github.com/kutovoys/xray-checker) | 953 | Go | AGPL-3.0 | 300s 周期、30s 超时、并发/周期溢出处理 |
| [zu1k/proxypool](https://github.com/zu1k/proxypool) | 4038 | Go | GPL-3.0 | Go 代理池实现，2023 年后基本停更；本次未深读 |
| [constverum/ProxyBroker](https://github.com/constverum/ProxyBroker) | 4177 | Python | Apache-2.0 | 老牌代理检查/池化框架；本次未深读 |

## 2. 短超时 + 多轮 vs 长超时单轮

### 2.1 各项目的超时与重试默认值

| 项目 | 单次判定超时 | 重试/多轮 | 发送速率/并发 | 证据 |
|---|---|---|---|---|
| ZMap | 发送阶段无逐目标超时；扫描结束后 `--cooldown-time` 默认 **8s** 收等候到响应 | `--probes` 默认 **1**；`--retries` 默认 **10**，但仅用于 `sendto` 失败，**不会重发未响应的探测** | 默认 **10000 pps** | [man page](https://github.com/zmap/zmap/blob/main/src/zmap.1.html#L116)、[state.c](https://github.com/zmap/zmap/blob/main/src/state.c#L64) |
| masscan | 无逐连接超时；扫描结束 `--wait` 默认 **10s** | `--retries` 在 **1 秒间隔**重发，且因无状态**不判断是否已收到回复**；源码未发现非零默认初始化（默认 0） | 默认 **100 pps** | [man page](https://github.com/robertdavidgraham/masscan/blob/master/doc/masscan.8.markdown#L113)、[main.c](https://github.com/robertdavidgraham/masscan/blob/master/src/main.c#L1598) |
| naabu（Go） | SYN **1s**；非 root 的 CONNECT **3s** | SYN/CONNECT 均默认 **3 次**；`-verify` 再用 TCP connect 复核开放端口 | SYN 默认 **1000 pps**；CONNECT 默认 **1500 pps** | [default.go](https://github.com/projectdiscovery/naabu/blob/dev/pkg/runner/default.go#L10)、[options.go](https://github.com/projectdiscovery/naabu/blob/dev/pkg/runner/options.go#L314) |
| lzr（Go） | `-t` 默认 **5s**（等待最后一次重传的窗口） | `-rt` 默认 **1s** 重传间隔，`-rn` 默认 **1** 个数据包重传 | 由 ZMap 或 `-rate` 控制 | [commandline_parse.go](https://github.com/stanford-esrg/lzr/blob/main/commandline_parse.go#L95) |

naabu 的 nmap 风格模板给出了“短超时 + 少量重试”的完整梯度：T0 5s/1 次，T2 3s/2 次，T3 1s/3 次（默认），T4 **700ms/2 次**，T5 **500ms/1 次**（[timing.go](https://github.com/projectdiscovery/naabu/blob/dev/pkg/runner/timing.go#L19)）。这是一份可直接对照的行业取值表。

### 2.2 单轮 1s 能发现多少：ZMap 论文数据

ZMap 论文（USENIX Security '13，Durumeric 等）给出三组关键数字（[PDF](https://www.usenix.org/system/files/conference/usenixsecurity13/sec13-paper_durumeric.pdf)）：

- **响应时间分布**：探测 430 万台主机，“99% 的 SYN-ACK 在约 1 秒内到达，99.9% 在 8.16 秒内到达”。默认 8 秒收尾窗口正是据此确定。
- **单探测覆盖率**：只发一个 SYN 就能覆盖约 **98%** 的“当时正在监听”的主机；继续增加探测，覆盖数在约 8 个 SYN 后进入平台。
- **对照表（100 万主机 / 443 端口 / 10 次平均）**：

| 扫描方式 | 归一化覆盖率 | 全网预计耗时 |
|---|---:|---:|
| Nmap 1 探测 | 0.814 | 62.5 天 |
| Nmap 默认（最多 2 探测） | 0.978 | 116.3 天 |
| ZMap 1 探测（默认） | **0.987** | 1 小时 09 分 |
| ZMap 2 探测 | **1.000** | 2 小时 12 分 |

结论很直接：**1 秒级超时拿掉约 99% 的可响应节点，第二轮补齐剩余约 1%**；而“每个节点等 5–8 秒”只多换回千分之一的尾部，却把每节点成本放大 5–8 倍。对 100 万级池子，吞吐量正比于 `worker 数 / 平均超时`，短超时多轮在单位时间召回上严格占优。

### 2.3 论文的适用边界

ZMap 的测量点是美国校园网、千兆链路。中国大陆直连境外的 RTT 更高（常见 150–350ms），但 TCP 握手仍在 1 秒内完成的占绝大多数；且本地审计样本（23,468 节点）可以直接用来校准 1s/2s/5s 的召回差异，不必照搬论文数值。论文同时说明其结论针对“单包扫描”，不涉及代理协议层验证。

## 3. 分阶段廉价预筛

### 3.1 lzr：TCP 完成后的逐层判定规则

lzr 不重新做 TCP 握手，而是接管 ZMap 已建立的半连接，按以下顺序判定（[README](https://github.com/stanford-esrg/lzr)、[论文 §5.1](https://lizizhikevich.github.io/assets/papers/lzr.pdf)）：

1. **零窗口过滤**：SYN-ACK 的 `window=0` 直接丢掉（中间盒/防护设备，不会真正收数据）。
2. **发送 ACK + 协议首包**：把 HTTP/TLS 等 handshake 的第一段数据挂在 ACK 上发出。
3. **收到任何数据 → 指纹识别并关闭**；HTTP 的判定是响应含 `HTTP`/`html`/`<h1>` 且不含 `HTTPS`；TLS 的判定是首字节为 `0x16/0x14/0x15/0x17` 且版本为 `0x0301–0x0304`（`0x0300` 记为 ssl）（[http handshake](https://github.com/stanford-esrg/lzr/blob/main/handshakes/http/handshake.go)、[tls handshake](https://github.com/stanford-esrg/lzr/blob/main/handshakes/tls/handshake.go)）。
4. **未收到 ACK → 带 PSH 重传一次**；仍无 ACK/RST → 判定“不是真实服务”，**立即放弃**。
5. **收到 ACK 但没有数据 → 关闭当前连接，换下一个 handshake**；直到命中或 handshake 用尽。

论文的关键量化依据：**约 40% 发了 SYN-ACK 的服务从不应答数据**；这些服务不可能完成 L7 握手，用“一个 ACK+数据包”就能剔除，而状态式扫描器必须为它们开 socket 并等满超时（论文 §5.2 原文：“non-acknowledging hosts can be filtered out by sending a single packet — an ACK with data”）。

超时取值：lzr 默认 `-t 5s` 只是“最后一次重传后等 5 秒”，不是每个 handshake 等 5 秒；`-rt 1s` 重传间隔、`-rn 1` 次重传。论文另外提到，完整推断服务端 TCP 状态按 RFC 1122 需要 8 次重传、最长 100 秒，但 lzr 用快速失败刻意不做这件事。

### 3.2 代理池项目：预筛就是 connect timeout

| 项目 | 是否有独立廉价阶段 | 各阶段取值 | 证据 |
|---|---|---|---|
| monosans/proxy-scraper-checker | 无；一次完整检查，连接阶段即预筛 | `max_concurrent_checks=512`；`connect_timeout=5s`；总 `timeout=10s`；**Checks are never retried** | [config.toml](https://github.com/monosans/proxy-scraper-checker/blob/main/config.toml#L56) |
| jhao104/proxy_pool | 有格式正则预检；之后 HTTP HEAD + HTTPS HEAD 两级 | `VERIFY_TIMEOUT=10s`；20 个检查线程；每 2 分钟全量 | [validator.py](https://github.com/jhao104/proxy_pool/blob/master/helper/validator.py#L49)、[setting.py](https://github.com/jhao104/proxy_pool/blob/master/setting.py#L58) |
| kutovoys/xray-checker | 无；直接走 Xray 实际协议检查 | `PROXY_CHECK_INTERVAL=300s`；`PROXY_TIMEOUT=30s`；并发默认 0=不限 | [config.go](https://github.com/kutovoys/xray-checker/blob/main/config/config.go#L35) |
| monosans/proxy-list | 无；每小时全量重检 | “re-checked every hour”，“verified minutes before the last commit” | [README](https://github.com/monosans/proxy-list/blob/main/README.md#L3) |

psc 的配置注释直接说明了成本结构：**“Nearly every proxy in a public list is dead and costs exactly this [connect_timeout] before being dropped”**。这与 Resin“87% 粗筛超时”的观察一致：死节点的成本就是一次连接超时。

对 Resin 的含义：现有“TCP connect 粗筛 → 3 URL 完整探测”已经是正确的两阶段结构；与成熟做法的差距主要在**粗筛超时长度**和**完整探测的失败即止**，而不是缺少阶段。

## 4. 调度：短命节点、死节点与重扫周期

### 4.1 各项目的实际策略

| 项目 | 新节点 | 存活节点 | 失败/死节点 | 周期 |
|---|---|---|---|---|
| jhao104/proxy_pool | 抓取后立即进入 `Checker("raw")` | 每 2 分钟全量重检 | `fail_count > MAX_FAIL_COUNT` 才删除；默认 `MAX_FAIL_COUNT=0`，即**首次失败即删** | 抓取 5 分钟、检查 2 分钟（[scheduler.py](https://github.com/jhao104/proxy_pool/blob/master/helper/scheduler.py#L54)） |
| monosans/proxy-list | 每轮重新抓取全部源 | 每小时全量重检 | 本轮失败即不进入新列表（无跨轮退避） | 每小时 |
| xray-checker | 订阅更新周期 300s | 每 300s 全量检查 | 无退避；周期超时则**跳过下一次**而不是重叠 | 300s（[envs.md](https://github.com/kutovoys/xray-checker/blob/main/docs/src/content/docs/configuration/envs.md)） |
| ZMap / masscan | 不区分 | 无状态全量扫 | 无节点状态、无退避 | 每轮全量 |

jhao104 的失败计数逻辑是：成功一次 `fail_count -= 1`，失败一次 `fail_count += 1`，然后 `if fail_count > maxFailCount: delete`（[check.py](https://github.com/jhao104/proxy_pool/blob/master/helper/check.py#L45)、[check.py#L130](https://github.com/jhao104/proxy_pool/blob/master/helper/check.py#L130)）。也就是说它有一个“连续失败的容忍计数”，但默认值是 0，等价于立即淘汰。

xray-checker 的调度说明给出了并发与周期的关系式：有并发上限时，一个周期最坏约 `⌈N / concurrency⌉ × PROXY_TIMEOUT`，因此 `PROXY_CHECK_INTERVAL` 至少要大于该值；周期跑不完只会跳过下一轮（[envs.md](https://github.com/kutovoys/xray-checker/blob/main/docs/src/content/docs/configuration/envs.md)）。

### 4.2 结论

在这些项目里**没有找到**“新节点优先队列 / 存活高频 / 死节点指数退避 / 自适应间隔”的完整实现。实际成熟策略是：

- 新节点：抓取后立即查（proxy_pool），或随订阅更新立即查（xray-checker）；
- 存活节点：固定短周期全量重检；
- 死节点：要么首次失败即删（proxy_pool，适合小池子），要么下一轮重新全量（monosans），要么依赖 48h 级别的上限退避（Resin 当前做法）；
- 对 100 万级池子，proxy_pool 的“首败即删”不适用；可迁移的是**固定周期的无状态全量粗扫**，配合短超时和有界重试。

## 5. Linux 瓶颈：conntrack、临时端口、TIME_WAIT

### 5.1 conntrack

内核文档（[nf_conntrack-sysctl.rst](https://github.com/torvalds/linux/blob/master/Documentation/networking/nf_conntrack-sysctl.rst)）：

- `nf_conntrack_max`：最大跟踪条目数；每个连接**按原方向/反方向各计一次**，所以表满时平均哈希链长度是 2。
- `nf_conntrack_tcp_timeout_syn_sent`：默认 **120s**。
- `nf_conntrack_tcp_timeout_time_wait`：默认 **120s**。

对连接式扫描的含义：每次 `connect()` 到无响应地址，都会在 conntrack 里留下一个 SYN_SENT 条目，即使 Go 侧 5 秒就放弃，条目仍可能保留到内核超时（默认 120s）。按本地 `nf_conntrack_max=260000` 估算，稳态新建连接速率上限约为 `260000 / 120 ≈ 2166 条/秒`（推断，前提是所有探测都经过 conntrack）。当前 6.5 节点/秒仅约 780 条并发条目，离上限很远。

社区侧“表满丢包”的典型现象与排查记录可参考 [keithmork/hugo-blog#8](https://github.com/keithmork/hugo-blog/issues/8)（社区经验，非项目官方）。

### 5.2 临时端口与 fd

内核文档（[ip-sysctl.rst](https://github.com/torvalds/linux/blob/master/Documentation/networking/ip-sysctl.rst#L1595)）：

- `ip_local_port_range` 默认 **32768–60999**，即 **28232** 个端口。
- `tcp_tw_reuse` 默认关闭；文档明确“不要在没有技术专家建议时修改”。

连接式扫描每个在途连接占一个本地端口，因此：

- 并发上限 ≈ 28232（同时受 fd 上限限制）；
- 吞吐上限 ≈ 端口数 / 超时：5s → 约 **5.6k/s**，1s → 约 **28k/s**；
- 成功连接由本地先关闭时会进入 TIME_WAIT（默认 60s）。按 0.087% 成功率、每秒数百次探测计算，TIME_WAIT 占用可忽略；它不是当前瓶颈。

naabu 在 Go 实现里显式处理了这两类资源：

- `fdLimitReserve=128`，`connectConcurrency()` 把连接并发压到“fd 软上限 - 128”，避免 “too many open files”（[fdlimit.go](https://github.com/projectdiscovery/naabu/blob/dev/pkg/runner/fdlimit.go#L7)）。
- `isLocalExhaustion()` 把 `EADDRNOTAVAIL`（源端口耗尽）、`EMFILE/ENFILE`（fd 耗尽）、`ENOBUFS`（缓冲区不足）识别为**本地失败**，并通过 `LocalDialFailures` 发出“结果可能漏报”的警告，而不是把目标判死（[connect.go](https://github.com/projectdiscovery/naabu/blob/dev/pkg/scan/connect.go#L30)）。

### 5.3 为什么 masscan/zmap 要自带 TCP 栈或 raw socket

- masscan：自带用户态 TCP/IP 栈，目标是 1000 万并发连接；同时避免内核在收到 SYN-ACK 后回 RST 把 banner 连接打断。README 明确列出三个内核旁路：custom network driver、user-mode TCP stack、user-mode synchronization（[README#L468](https://github.com/robertdavidgraham/masscan/blob/master/README.md#L468)、[README#L477](https://github.com/robertdavidgraham/masscan/blob/master/README.md#L477)、[README#L105](https://github.com/robertdavidgraham/masscan/blob/master/README.md#L105)）。其源端口默认在 40000–60000 随机选，并建议用 iptables 过滤，防止本机内核干扰（[man page](https://github.com/robertdavidgraham/masscan/blob/master/doc/masscan.8.markdown)）。
- ZMap：在以太网层用 raw socket 发包，缓存以太网头，避免逐包路由查找、ARP 查找和 netfilter 检查；内核不会建立 TCP 会话（[论文 §2](https://www.usenix.org/system/files/conference/usenixsecurity13/sec13-paper_durumeric.pdf)）。代价是需要 root/raw 权限，并且 lzr 还需要 iptables 规则阻止内核回 RST。

对 Resin 的边界：这些方案都需要 root 或 `CAP_NET_RAW`，与“不引入 root/raw 优先”的约束冲突；它们解决的是 10 万–1000 万 pps 的问题，不是 6.5 节点/秒的问题。

## 6. 可移植到 Go 连接式探测的做法

以下做法全部不需要 root，按证据强弱排列：

1. **把 connect 超时降到 1–2s 量级，用跨轮重试补尾部。** 依据 ZMap：99% 响应在 1s 内、99.9% 在 8.16s 内；2 探测把覆盖率从 0.987 提到 1.000。naabu T4/T5 模板也把 connect 超时压到 500–700ms。建议先在本地 23,468 样本上对比 1s/2s/5s 的“最终可用率”，再定值。
2. **重试间隔 ≥1s，不要背靠背重发。** masscan README 解释：会丢包的路径往往也会丢紧随其后的包，所以重传索引用 `i + rate`，即约 1 秒后（[README#L448](https://github.com/robertdavidgraham/masscan/blob/master/README.md#L448)）。
3. **区分“确定失败”和“未知失败”。** `ECONNREFUSED` 是端口关闭，可立即判死；`timeout` 是未知，应留待下一轮；`EADDRNOTAVAIL/EMFILE/ENFILE/ENOBUFS` 是本地资源问题，必须 fail-open，不能记为节点失败（naabu 的 `isLocalExhaustion` 是现成范本）。
4. **并发按 `min(fd软上限-128, CPU预算, conntrack预算)` 计算，而不是只看 worker 数。** 当前 fd 65536、端口 28232、conntrack 26 万，分别对应 65k、28k、约 2.1k/s 的约束；实际瓶颈是 CPU 172%/200%，所以 52 worker 是合理区间，不应盲目提到数百。
5. **完整探测做“首 URL 失败即止”。** lzr 证明约 40% 的 SYN-ACK 服务从不应答数据；psc 用 `connect_timeout` 与总 `timeout` 分离，且不重试。对“从未成功过”的节点，先只跑 1 个 URL/204 校验（4s），成功后再跑剩余 URL，可把 14% 连接成功节点上的 3×8s 成本压到约 1×4s。
6. **DNS 与连接失败分开处理。** 已有 R3（DNS 错误放行）与 naabu 的本地失败分类一致；不要用系统解析失败替 DoH 链下结论。
7. **速率限制器 + 并发信号量分离。** naabu 用 `rate`（pps）和 `sizedwaitgroup`（并发）两个维度；只限并发会让慢节点拖住整个池子，只限速率又可能瞬间打满 fd。

## 7. 针对本地问题的推荐排序

前提：1.08M 未成功 http/socks、52 个 bulk worker、实测 6.5 节点/秒、46 小时/轮；粗筛 5s、约 86% 超时；完整探测 3 URL × 6s。以下效果为**推算**（按 design 的 4.4s 粗筛 + 14% 连接成功 × 3×8s 复算），不是实测：

### P0：粗筛超时阶梯 + 跨轮重试（不引入 root，改动最小）

- 第 1 轮：所有未成功节点用 **1.5–2s** connect；成功者进入完整探测；超时者不判死，标记“待重试”。
- 第 2 轮：仅对第 1 轮超时者用 **5s** connect，且放在**下一个调度周期**（间隔 ≥ 数分钟/小时），不要同轮背靠背。
- 依据：ZMap 99%/1s、99.9%/8.16s；2 探测补齐 1.3% 覆盖率；masscan 1s 间隔重传。
- 推算：粗筛平均成本从约 4.4s 降到约 1.5–2s，单节点总成本从约 7.8s 降到约 5–5.5s，全量周期从 46h 降到约 **30–33h**；若只做粗筛（完整探测另算），粗筛阶段可从约 24h 降到约 **8–10h**。
- 风险：1s 以下可能少于 Linux 初始 RTO（约 1s），等于只发 1 个 SYN；建议下限 1.5s，并用本地样本校准。

### P1：完整探测首 URL 失败即止

- 对“从未成功过”的节点，完整探测先跑 1 个 URL/204（4s）；失败即结束，成功的 0.1% 再跑剩余 2 个 URL。
- 依据：lzr 40% 的 SYN-ACK 服务不应答数据；psc “connect_timeout 5s + 总 10s、不重试”；naabu `-verify` 的两段式确认。
- 推算：完整探测阶段从约 18.7h 降到约 **3–5h**，与 P0 叠加后全量周期可到约 **12–18h**（仍以实测为准）。
- 风险：3 URL 可能承担不同校验职责（如出口、媒体）；需确认首 URL 的 204 校验足以代表“可用”，否则只对“从未成功过”的节点降级。

### P2：粗筛周期与完整探测解耦 + 新节点优先

- 未成功节点的**粗筛**单独按 12–24h 滚动；完整探测只跟随粗筛成功事件，不再让 3 类任务各自触发粗筛（已有 R1 复用，可进一步把粗筛结果作为唯一入口）。
- 新导入节点在导入后的第一个调度周期内优先粗筛（proxy_pool 的“抓取后立即检查”是同类证据）。
- 依据：monosans 每小时全量、proxy_pool 2 分钟全量、xray-checker 300s 全量；免费代理的存活窗口远短于 48h，**扫描频率比单轮完整性更能决定召回**。
- 风险：粗筛频率提高会线性增加 CPU；在 200% 配额已用 172% 的情况下，需要先做 P1 降成本，再提频率。

### P3：本地资源失败 fail-open

- 把 `EADDRNOTAVAIL/EMFILE/ENFILE/ENOBUFS` 从“节点失败”里剔除，记录为本地失败并告警；否则一次端口/conntrack 抖动会把大量可用节点标成死节点，直接损失召回。
- 依据：naabu `isLocalExhaustion` + `LocalDialFailures` 警告；内核文档的端口/conntrack 上限。
- 这是正确性修复，优先级应不低于性能优化，但改动局部。

### P4：容量与 conntrack 护栏

- 保持新建连接速率低于约 **2000/s**（26 万 conntrack / 120s），监控 `/proc/sys/net/netfilter/nf_conntrack_count`、`ss -s`、`netstat -s` 的 listen overflows。
- 当前 6.5/s 无需改内核参数；不要为了“优化”去改 `tcp_tw_reuse`（内核文档明确反对）。
- 只有确认要 >5k/s 且允许 root 时，才评估 raw SYN（zmap/masscan 路线）；那时还要处理 iptables RST 抑制和用户态 TCP 栈，成本远高于收益。

### P5：用现有审计样本先验证

- 用 23,468 节点的审计集，在 1s/2s/5s 三档下重放，记录“最终可用数”和“误杀数”；这比继续读项目更快确定本地最优超时，也能验证 zmap 的 99%/1s 在中国—境外路径上是否成立。
- 这是所有参数上线前的门槛；没有这组数据，P0/P1 的推算只能算假设。

**推荐顺序：P3（正确性）→ P0（最大收益/最低风险）→ P1（次大收益）→ P5（校准）→ P2（提频）→ P4（护栏）→ raw（最后手段）。**

## 8. 风险与不适用项

- **proxy_pool 的“首次失败即删”不适用。** 它面向小规模、可持续补源的池子；Resin 的 100 万节点删掉后无法快速补回，且 0.087% 的可用率意味着大量“当前死”的节点未来可能复活。
- **monosans 的每小时全量不适用。** 它的池子规模和检查成本远小于 100 万；可迁移的是“固定周期全量”的原则，不是小时级频率。
- **xray-checker 的 30s 超时不适用于粗筛。** 那是实际协议检查（含 Xray 启动/握手）；TCP 存活判定应按 ZMap/naabu 的 1–3s。
- **zmap/masscan/lzr 的 raw 路线不满足当前约束。** 需要 root/`CAP_NET_RAW`；lzr 还需要 iptables 规则阻止内核 RST；masscan 的用户态栈不支持 L7 代理验证。
- **论文数据不是本地数据。** ZMap 的 1s/8.16s 分布来自美国校园网；中国—境外链路的 RTT 和丢包不同，必须用本地审计样本复核。
- **conntrack 速率上限是推算。** 若服务的出站流量被 cgroup/透明代理排除在 netfilter 之外，实际不产生 conntrack 条目；需要用 `nf_conntrack_count` 实测确认。

## 9. 未找到 / 未验证

- 没有找到 zmap/masscan/naabu/lzr 官方给出的“单轮 1s 相对 5s 的代理可用率召回”数据；现有量化只到“TCP 响应/端口开放”层面，代理协议层的召回需要本地测量。
- 没有找到这些代理池项目实现“死节点指数退避/自适应间隔”的源码证据；结论是“未实现”，不是“实现了但未读到”。
- masscan 的 `--retries` 默认值未在 man page 标注；源码中仅见 `SET_retries` 赋值，未发现非零默认初始化，因此文中按“默认 0、需显式开启”表述，未实际运行 `masscan --help` 验证。
- xray-checker 只读了 `config/config.go` 与 `envs.md`，未深读其检查器实现；其“30s 超时”含义以配置说明为准。
- zu1k/proxypool 与 constverum/ProxyBroker 仅列入候选表，未做源码级核对。

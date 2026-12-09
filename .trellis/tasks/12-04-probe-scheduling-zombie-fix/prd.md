# 探测调度修复部署与僵尸节点治理

## Goal

让百万级免费节点池的可路由量级从当前 ~968 提升到源质量允许的上限（预期 1.5k–3k），消除两类系统性损失：
1. 线上旧二进制的驱逐 bug 正在永久误杀可恢复节点（~288/h）。
2. 明文 HTTP fallback 探测"成功"但不产生延迟记录的僵尸节点（187 个）永远无法进入可路由视图，且白占保活吞吐。

## Background（已核实事实）

- 线上运行 `b51ae728-dirty`（12-03 22:04 构建），对应 HEAD 提交；工作区有 1326 行未提交修复已通过 build + probe/topology/node 测试。
- HEAD 驱逐条件 `!HasOutbound && LastError != ""` 与死节点 outbound 释放机制冲突：任何一次探测失败的死节点被立即永久驱逐，绕过 72h 宽限期。昨天以来驱逐 34.7 万，其中导入窗口 3h 内 22.5 万。evicted 标记跨刷新继承、永不回流。
- 工作区修复：驱逐仅限 `outbound build:` 前缀错误；三车道 worker（recovery 60%/maintenance 20%/bulk 20%）；known-dead 30min 快速复测；协议节点无出口 4h trace 重试；http/socks 死节点 7 天上限退避；coarse TCP 预筛（3s，每 5 次失败强制放行）；健康保活 30s→10min。
- 僵尸节点根因（已复现确认）：145 个 trojan（96 个集中在端口 59443 同一机场）+ 42 个 http/socks，HTTPS 穿透失败、仅明文 fallback 成功。`performLatencyProbe` 判定成功→解除熔断，但 `result.Latency=0`（明文无 TLS 握手事件）→不写延迟表→`HasLatency()=false`→永远卡在可路由条件 6。同时 egress trace（https cloudflare）从未成功→无出口 IP→条件 4 也卡住。它们以 10min 间隔被反复保活探测，每次"成功"却零进展。
- 独立 Go 程序复现：自定义 DialContext + 明文 HTTP 目标时 TLSHandshakeStart/Done 不触发，latency=0；HTTPS 目标正常。`DirectFetcher` 已有 RTT fallback 逻辑（requestDone.Sub(requestStart)），但 `HTTPGetViaOutbound` 没有。
- 当前漏斗（DB 实测）：池 1,192,044 → 曾 trace 成功 1,352 (0.11%) → 存活 1,367 → 有出口 968 → 可路由 ~968。协议节点 vless 0.59%、ss 1.68%、vmess 0.69%、trojan 0.15%（异常低，因僵尸问题）；http/socks 0.056%。
- 免费池 0.1% 量级本身符合预期；上万可用需换源，不是调过滤条件能解决的。

## Requirements

- R1 部署工作区版本到线上（修驱逐 bug + 新调度）。重启需用户授权。
- R2 修复僵尸节点：明文 fallback 成功时用请求 RTT 作为延迟样本写入延迟表（方案 A），使节点满足 HasLatency 条件；同时对无出口 IP 的存活节点缩短 trace 重试间隔至 30min（方案 C），加速补齐出口。
- R3 部署后观察验证：驱逐速率降至 ≈0；known-dead 恢复通道生效；僵尸节点在 1–2 探测周期内获得延迟记录；可路由数上升。
- R4 （可选，P0 稳定 24h 后决定）对 harvester 订阅调 restore-evicted-nodes，放回被误杀的 58,716 个 hash。

## Out of Scope

- 不改平台过滤条件（六条件不变）。
- 不换订阅源、不扩大采集。
- 不做吞吐采样/评分（已有计划文档标记暂不实施）。
- 不重构稳定代码；R2 改动限于 performLatencyProbe + HTTPGetViaOutbound RTT fallback + trace 间隔调整，~30–50 行。

## Acceptance Criteria

- [ ] AC1 线上二进制版本包含工作区修复（system/info git_commit 或构建时间确认）。
- [ ] AC2 部署后 1h 内 `[ephemeral] evicted` 日志总量 < 10（对比基线 ~288/h）。
- [ ] AC3 部署后 2h 内，原 187 个僵尸节点中 ≥80% 获得延迟记录（node_latency 表或 API reference_latency_ms 非空）。
- [ ] AC4 可路由节点数（Default 平台 routable_node_count）较部署前基线上升 ≥10%。
- [ ] AC5 `go build ./...` 与 probe/topology/node/netutil 包测试通过。
- [ ] AC6 服务内存不超过 systemd MemoryMax 2.5G，主机可用余量 ≥2GiB。

## Risks & Rollback

- 重启中断现有连接 ~30s；回滚 = 恢复旧二进制 + systemctl restart。
- R2 RTT fallback 延迟精度低于 TLS 握手测量，但优于无记录；不影响 P2C 评分逻辑（仍用 TD-EWMA）。
- restore-evicted（R4）瞬间增池 ~5%，内存 +~60MB；大部分仍死节点会被新调度正确退避。收益不确定，延后决定。

## Progress

- 2026-12-04：完成全链路梳理与成功率复核；定位驱逐 bug 与僵尸节点根因并复现；工作区修复已 build+test 通过；Trellis 任务创建。
- 2026-12-04 R2 完成：`HTTPGetViaOutbound` 增加 RTT fallback（请求成功且无 TLS 握手样本时用往返时延）；`scanEgress` 对未熔断且无出口 IP 的节点把重试间隔收紧到 `knownDeadProbeInterval`（30min）。新增 4 个测试；`go build ./...`、`go test ./internal/netutil/ ./internal/probe/` 通过。暂存二进制已按生产 tag 构建到 `/tmp/resin-staging`（revision b51ae728, modified）。
- 2026-12-04 R1 完成：旧二进制备份到 `backups/resin-b51ae728-20261204`（sha256 3b5bb794…）；新二进制替换 `/dData/resin/bin/resin`（sha256 0a5352f9…），09:42:28 重启，bootstrap 09:43:25 完成。
- 2026-12-04 R3 进行中：2 小时观察采样（每 5 分钟）写入 `/tmp/resin-observe.tsv`，采样总节点/健康/出口/可路由/存活无延迟/驱逐。
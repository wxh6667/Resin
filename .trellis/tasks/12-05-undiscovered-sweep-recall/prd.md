# 未发现节点召回：缩短 http/socks 扫描周期与粗筛复用

## Goal

把"从未成功过"的 http/socks 节点的扫描周期从 7 天缩短到约 2 天，召回当前被漏掉的一半可用 http/socks 节点；不降低其他环节的召回，不挤占恢复与保活车道。

## Background（已核实事实）

- 2026-12-05 抽样审计（23,468 个节点，非 80/443 端口，与服务同为直连路径；生产构建 tag；204 校验；5s/4s/4s 超时）：

| 类型 | 样本 | 实测可用 | 可用率 | 池内估算 | 线上健康且有出口 |
|---|---|---|---|---|---|
| http | 8000 | 7 | 0.087% | ~409 | 166 |
| socks | 8000 | 6 | 0.075% | ~332 | 174 |
| vless | 2000 | 3 | 0.150% | ~63 | 28 |
| vmess | 1999 | 5 | 0.250% | ~24 | 17 |
| shadowsocks | 1000 | 0 | 0% | 0 | 10 |
| trojan | 2000 | 0 | 0% | 0 | 0 |
| hysteria2 | 469 | 4 | 0.853% | ~4 | 6 |

- 审计里"实测可用"的 http/socks 节点，线上 `last_latency_probe_attempt` 停留在 12-03/12-04（导入时的首轮扫描），之后从未复测。
- 原因：未成功过的 http/socks 节点，延迟间隔取 `dead_probe_max_interval`（168h），出口间隔取 `egress_retry_interval_slow`（168h）。全池 107 万 http/socks 中，24h 内被探测过的只有 6,554 个。
- 每个未成功节点每轮扫描会排 3 个任务（latency / authority / egress），每个任务各自做一次粗筛拨号。粗筛 5s、86% 的节点 TCP 超时，按当前 bulk 车道 25 个 worker 计算，即使把间隔改成 48h，实际扫描一遍也要约 8 天。
- 协议节点（vless/vmess/trojan/ss/hysteria2）未成功时出口重试是 4h，召回充分；80/443 端口的协议节点（CDN 前置）是当前可路由的主体（vless 413、ss 88、vmess 80、hysteria2 18、trojan 3），不在本次改动范围。
- 粗筛用系统解析器解析 server 域名，完整探测用 sing-box 的 DoH 链；系统解析失败时粗筛会把节点当死节点拦掉。

## Requirements

- **R1 粗筛结果复用**：同一节点在 120s 内已有粗筛拨号失败时，其他类型的任务直接按粗筛失败处理，不再重复拨号；复用的拒绝不增加连续失败计数，不影响 fail-open 节奏。拨号成功要清除复用标记。
- **R2 车道配比**：bulk 40% / recovery 45% / maintenance 15%（当前 20/60/20）。
- **R3 粗筛 DNS 错误放行**：拨号错误是 DNS 解析错误时直接放行完整探测，不计数。
- **R4 运行时配置**：`dead_probe_max_interval` 与 `egress_retry_interval_slow` 从 168h 改为 48h（部署时通过 API PATCH，热生效）。
- **R5 保持召回**：latency / authority / egress 三类任务都保留；健康节点、known-dead、协议节点的现有节奏不变；fail-open、204 校验、平台六条件不变。

## Out of Scope

- 不提高 `RESIN_PROBE_CONCURRENCY`（保持 128）。
- 不改探测出口，不改订阅源。
- 不为域名节点在粗筛里接入 DoH 解析（保留 fail-open 兜底）。

## Acceptance Criteria

- [ ] AC1 `go build ./...`、`go vet`、`go test ./internal/netutil/ ./internal/probe/ ./internal/config/` 通过；`cmd/resin` 无新增失败。
- [ ] AC2 新增测试覆盖：同节点 120s 内第二个任务不再拨号且不增加 `CoarseFails`；拨号成功后复用标记清除；DNS 错误放行且不计数；`allocateLaneWorkers` 新配比。
- [ ] AC3 部署后 48h 内：健康且有出口的 http/socks 节点数从部署前基线（~340）提升到 ≥600；24h 内被探测过的 http/socks 节点数 ≥20 万。
- [ ] AC4 部署后：Default 可路由数不低于部署前基线；59443 端口 trojan 健康数保持 0；known-dead 与协议节点的恢复节奏不变。

## Risks & Rollback

- bulk 车道从 25 提到 51 个 worker，recovery 从 76 降到 57：协议节点 4h 出口重试约占 30 个 worker，known-dead 30min 复测约占 5 个，余量充足但突发时排队变长。
- 扫描周期缩短后，完整探测失败日志会上升（更多节点被实际探测），这是预期代价。
- 回滚：还原代码与两处运行时配置；已部署则恢复旧二进制并重启。

## Progress

- 2026-12-05：抽样审计完成，确认 http/socks 漏召；创建任务。
- 2026-12-05：R1/R2/R3 实现完成（`coarseFailedAt` 复用、DNS 放行、车道 45/15/余量），新增 6 个测试；trellis-check 复核通过并修正低并发下车道总和超出预算的问题。`go build`、`go vet`、`go test ./internal/node/ ./internal/probe/ ./internal/netutil/ ./internal/config/` 通过。
- 2026-12-05 21:20 部署：备份 `backups/resin-cbba135f-20261205`，新二进制 sha256 `9907d486…`；运行时配置 `dead_probe_max_interval` 与 `egress_retry_interval_slow` 已 PATCH 为 48h。部署前基线：可路由 978、健康 1082、http/socks 健康且有出口 339、24h 内被探测的 http/socks 7,266。
- 观察中：`/tmp/resin-observe-recall.tsv`，每 5 分钟采样，48 小时。

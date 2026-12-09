# 探测过滤链修复：明文假健康与粗筛盲区

## Goal

消除过滤链里三处持续浪费探测容量、污染健康数的缺陷，让健康节点与可路由节点的口径一致，并把 known-dead 节点的无效完整探测压下来。

## Background（已核实事实）

线上快照（2026-12-05 18:20）：池 1,192,137；健康 957；Default 可路由 699；258 个健康节点没有出口 IP（148 个 trojan，其中 99 个在 59443 端口；110 个 http/socks）。

- **假健康**：用节点出站直接探测 4 个 trojan 样本，HTTPS 目标全部报 `http: server gave HTTP response to HTTPS client`，明文 `http://www.gstatic.com/generate_204` 返回 200（真实 gstatic 返回 204），耗时 67–88ms。服务器自己回页面，不是可用代理。12-04 的 R2 给明文成功补了 RTT 延迟样本后，这些节点从"存活但无延迟"变成了"健康"。
- **http/socks 健康无出口节点**：12 个样本中 11 个明文 204 正常、HTTPS 证书过期/自签/域名不符（中间人劫持），1 个明文 200（假）。它们不可用于 HTTPS，但按当前口径算健康。
- **粗筛豁免**：`coarseProbe` 只对"熔断且从未有过出口 IP"的节点生效。known-dead（熔断 + 有过出口，1813 个）每 30 分钟做一次完整探测，3 个 URL 各最多 6s。12-05 日志里 10 个 http/socks 节点各跑了 22–29 次完整探测，全部 TCP dial 超时，粗筛一次没拦。
- **粗筛超时**：`main.go` 的 dialer 自带 `Timeout: 2s`，把运行时配置 `coarse_dial_timeout=3s` 压掉；完整探测的服务器连接超时是 sing-box 的 5s。直连实测 265 个服务侧 dial 超时节点：171 个 6s 内连不上，94 个能连，其中约一半需要 1–5.4s。
- **环境（非本任务范围）**：resin.service 被 `/usr/local/sbin/redirect-local.sh:14` 的 cgroup 规则排除在主机透明代理之外，探测走直连。12-05 14:00–15:00 有 713 个曾可路由的节点集中熔断，同期主机直连 Cloudflare 超时。可路由从 12-04 的 1234 掉到 699，主因在此。

## Requirements

- **R1 明文目标校验**：含 `generate_204` 的探测目标（明文或 HTTPS）必须返回 204，否则该次请求按失败处理。其他目标行为不变。
- **R2 粗筛覆盖所有熔断节点**：包括 known-dead。健康节点、UDP-only 协议、缺少 server/server_port 的节点仍然豁免；每 `coarse_fail_open_every` 次连续失败强制放行一次完整探测的行为不变；粗筛失败仍只记录尝试，不计入熔断计数。
- **R3 粗筛超时只由配置控制**：去掉 dialer 自带超时，默认 `coarse_dial_timeout` 提到 5s，与完整探测的服务器连接超时对齐。
- **R4 保持不变**：平台六条件、驱逐判定、调度间隔、延迟记录逻辑（含 R2 的 RTT fallback）、探测出口（直连）。

## Out of Scope

- 不改探测出口，不动主机 iptables 或 sing-box 配置。
- 不要求延迟探测必须 HTTPS 成功才算健康（被中间人劫持的 http/socks 代理仍算健康）。
- 不部署、不重启服务；部署需用户另行授权。
- 不做 R4 restore-evicted-nodes。

## Acceptance Criteria

- [x] AC1 `go build ./...` 与 `go vet`（netutil/probe/config/cmd/resin）通过；`go test ./internal/netutil/ ./internal/probe/ ./internal/config/` 通过。`cmd/resin` 除 HEAD 既有的 `TestBootstrapRestoresChainModeBeforeWarmingOutbounds`（两个子用例）外无其他失败，该失败已在干净的 HEAD worktree 上复现，与本任务无关。
- [x] AC2 新增或更新的测试覆盖：期望状态 204 通过、200 被拒绝；known-dead 节点 TCP 失败时被粗筛拦截且不增加熔断计数；健康节点仍豁免；fail-open 仍生效；`coarse_dial_timeout` 默认 5s 且 `Normalize` 兜底为 5s。
- [ ] AC3 部署后 24h 内（部署需授权）：59443 端口 trojan 的健康数降到 0（21:09 已为 0）；known-dead 节点的完整延迟探测次数较部署前下降 ≥70%（实测约 40%，多数 known-dead 是 CDN 前置节点、TCP 可达，粗筛拦不住）；Default 可路由数不低于部署前基线（19:46 为 656，21:09 为 1000）。

## Risks & Rollback

- 粗筛覆盖 known-dead 后，TCP 暂时不可达但实际可用的节点恢复会延迟：连续 5 次粗筛失败（30min 间隔约 2.5h）后，下一次放行完整探测。
- 204 校验会拒绝把 `generate_204` 改写为 200 的透明代理（罕见）。
- 粗筛超时从 2s 提到 5s，单次死节点粗筛成本上升，但省掉的是 15–18s 的完整探测。
- 回滚：还原代码；已部署则恢复旧二进制并重启。

## Progress

- 2026-12-05：完成过滤链整体梳理与线上数据核对；创建任务。
- 2026-12-05：R1/R2/R3 实现完成（netutil `ExpectedStatus`、probe `ExpectedStatusForURL` 与 `coarseProbe`、main.go 粗筛 dialer 与探测 fetcher、config 默认 5s），新增 5 个测试用例。`go build ./...`、`go vet`、`go test ./internal/netutil/ ./internal/probe/ ./internal/config/` 通过；`cmd/resin` 仅剩 HEAD 既有失败。trellis-check 复核通过，修正 1 处注释。未提交、未部署。
- 待办：部署需用户授权；部署时把持久化的 `coarse_dial_timeout` 从 3s 更新为 5s，然后按 AC3 观察 24h。
- 2026-12-05 19:58 部署：备份 `backups/resin-0a5352f9-20261205`，新二进制 sha256 `cbba135f…`，20:01 启动完成；`coarse_dial_timeout` 已 PATCH 为 5s。
- 2026-12-05 21:09 观察：健康 913 → 1104，Default 可路由 656 → 1000，known-dead 1845 → 1511，健康无出口 258 → 104，59443 trojan 99 → 0。known-dead 完整延迟探测约降 40%（CDN 前置节点 TCP 可达，粗筛不拦）。抽样审计（23,468 节点）确认 http/socks 存在漏召，转入任务 `12-05-undiscovered-sweep-recall`。

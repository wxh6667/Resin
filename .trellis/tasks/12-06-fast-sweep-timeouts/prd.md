# 扫描提速：短超时阶梯与完整探测预算

## Goal

把未成功 http/socks 节点的全量扫描周期从实测约 46h 降到 13–20h，不降低召回。依据：本地 6000 节点 2s/5s 对照校准（`research/calibration-results.md`）与开源调研（`research/fast-sweep-research.md`）。

## Background（已核实事实）

- 校准（同一批 6000 个随机 http/socks，直连路径，生产构建 tag）：
  - 粗筛通过：2s=666 (11.10%)，5s=669 (11.15%)；完整探测可用：2s=3，5s=5。
  - 5s 多通过的 71 个节点里仅 2 个最终可用，且它们在 5s 轮连接耗时 284ms/178ms（偶发抖动，非慢连接）。**真正连接 >2s 且可用的节点：0。**
  - 5 个可用节点里 4 个靠 fallback URL 成功。**"首 URL 失败即止"会丢 80% 召回，不可采用。**
  - 平均粗筛耗时：2s=1.83s，5s=4.41s。死节点占 88.8%。
- 成本模型（52 bulk worker、108 万节点、粗筛复用）：现状 4.92s/节点 → 28.4h；2s 粗筛 2.33s/节点 → 13.5h；加完整探测 8s 总预算 2.22s/节点 → 12.8h。实测 overnight 约 6.5/s（含调度开销），模型是纯扫描上限。
- ZMap 论文：99% SYN-ACK 在 1s 内、99.9% 在 8.16s 内；单探测覆盖 98.7%，第二探测补到 100%。naabu connect 3s/SYN 1s、重试 3；psc 512 并发/5s 连接/不重试。
- Linux 瓶颈远未触及：conntrack 26 万上限 ≈ 2166 新建/s，临时端口 28K，fd 65536。当前 6.5/s。
- naabu 把 `EADDRNOTAVAIL/EMFILE/ENFILE/ENOBUFS` 识别为本地资源失败并 fail-open，不判节点死。Resin 目前把这些当普通连接失败计数。

## Requirements

- **R1 粗筛超时阶梯**：未成功节点（`LastEgressUpdate == 0`）的粗筛用短超时（默认 2s，运行时配置 `coarse_dial_timeout_short`）；短超时失败的节点不判死，下一轮调度用长超时（现有 `coarse_dial_timeout` 5s）重试。known-dead 与健康节点不受影响。实现方式：`NodeEntry` 记录上次粗筛是否短超时失败（运行时字段），`coarseProbe` 据此选超时；跨轮自然重试，不做同轮背靠背。
- **R2 完整探测总预算**：对未成功节点的 latency 探测，整次 `performLatencyProbe`（含全部 URL 与 samples）加总预算上限（默认 10s，运行时配置 `probe_total_budget`），超预算即停止尝试剩余 URL 并按失败处理。保留全部 fallback URL（校准证明 fallback 承担 80% 召回）。known-dead 与健康节点不受影响。
- **R3 本地资源失败 fail-open**：粗筛拨号错误为 `EADDRNOTAVAIL`/`EMFILE`/`ENFILE`/`ENOBUFS` 时直接放行完整探测，不计数、不写复用标记（与现有 DNS 放行同路径）。
- **R4 保持不变**：fail-open 每 N 次强制放行、204 校验、平台六条件、车道配比、48h 扫描周期、粗筛复用窗口。

## Out of Scope

- 不引入 raw socket / root / masscan / zmap。
- 不改 `RESIN_PROBE_CONCURRENCY`（128）与车道配比。
- 不做"首 URL 失败即止"（校准否决）。
- 不改内核参数（conntrack/端口/tw_reuse）。

## Acceptance Criteria

- [ ] AC1 `go build ./...`、`go vet`、`go test ./internal/node/ ./internal/probe/ ./internal/config/ ./internal/netutil/` 通过；`cmd/resin` 无新增失败。
- [ ] AC2 新增测试：短超时选择逻辑（未成功+上轮短超时失败→长超时；其余→短超时）；总预算截断（超预算停止剩余 URL、按失败记录）；本地资源错误放行且不计数；配置默认值与 Normalize。
- [ ] AC3 部署后 24h：http/socks 每小时探测量 ≥4 万（现状约 2.5 万）；全量周期推算 ≤20h；Default 可路由数不低于部署前基线；59443 trojan 保持 0。
- [ ] AC4 部署后 48h：http/socks 健康且有出口 ≥600（上一任务 AC3 延续）。

## Risks & Rollback

- 2s 粗筛在本地样本零误杀，但样本外可能存在慢连接可用节点；跨轮 5s 重试兜底，最坏延迟一个周期。
- 10s 总预算切掉极少数慢速可用节点（校准中 1 个 9.5s 节点在 8s 预算下被切，10s 保留）；下一轮仍有机会。
- 回滚：还原代码与新增配置项；已部署则恢复旧二进制并重启。

## Progress

- 2026-12-06：调研完成（zmap/masscan/naabu/lzr/代理池项目）；本地 6000 节点 2s/5s 校准完成；创建任务。
- 2026-12-06：R1/R2/R3 实现完成，新增 9 个测试；主 Agent 补 PATCH 白名单与校验；trellis-check 复核通过并补 PATCH 测试。复核指出短/长交替会把平均粗筛抬到 3.5s，改为"短超时失败后持续长超时直到成功"（sticky escalation），更新 design 与测试，重跑全绿。
- 2026-12-06 17:21 部署：备份 `backups/resin-9907d486-20261206`，新二进制 sha256 `3531e49d…`；新配置默认生效（short 2s、budget 10s）。部署前基线：可路由 556、健康 568、http/socks 健康且有出口 302。
- 观察中：`/tmp/resin-observe-recall.tsv`，每 5 分钟采样，24 小时。

# 消除转发路径拨号无界导致的 SYN-SENT 半开连接积压

## Goal

把 resin 进程内 SYN-SENT 半开连接的存活上限从内核 `tcp_syn_retries=6` 的约 131 秒压到 5 秒，并为转发路径增加在途拨号闸门与不可路由节点过滤，使实测峰值约 880 条的积压不再复现。

## Background（已核实事实，2026-12-08）

- 现场：用户报告 resin 进程积压约 880 个 SYN-SENT。17:29 重启后本机 `ss -tan state syn-sent` 为 25 条，`ss -tanp` 确认全部属于 pid 943170（resin）。
- 25 条稳态与 probe 新限流吻合：`RESIN_PROBE_RATE_PER_SECOND=8` × 平均拨号超时 2–5s。probe 侧已有 `coarse_dial_timeout_short=2s`、`coarse_dial_timeout=5s`、`RESIN_PROBE_TIMEOUT=6s` 与 `internal/probe/ratelimit.go` 全局速率门，贡献有界。
- 转发侧无界：`internal/proxy/transport.go:133`、`:156` 的两个 `http.Transport` 只设置 `IdleConnTimeout`，没有拨号超时、TLS 握手超时、响应头超时；`internal/proxy/tunnel.go:225`（经节点 CONNECT）与 `:299`（直连 CONNECT）的 `DialContext` 只依赖调用方 ctx。`forward.go:348` 传入 `r.Context()`，`socks5.go:129` 传入无 deadline 的 `baseCtx`。客户端保持连接而目标黑洞时，单条拨号会占满内核重试窗口。
- 内核窗口：本机 `net.ipv4.tcp_syn_retries=6`；Linux `Documentation/networking/ip-sysctl.rst` 明确默认 6 时最后重传约 67s、最终失败约 131s。
- SYN-SENT 明细中同时存在代理节点端口和真实目标站点 IP（如 `172.253.122.102:443`、`162.125.8.1:443`、`104.21.24.152:8443`），说明 probe 与转发两条路径都在贡献；另有 `169.254.169.254:80`，即订阅中存在链路本地地址的垃圾节点，且代码没有特殊用途地址过滤。
- 业界对照：sing-box 默认 `TCPConnectTimeout = 5s` 并落到 `net.Dialer.Timeout`（`constant/timeout.go`、`common/dialer/default.go`）；v2ray-core 即使收到 ctx 仍显式 `net.Dialer{Timeout: 16s}`（`transport/internet/system_dialer.go`）；jhao104/proxy_pool 校验超时 10s（`setting.py`）。业界共识是让失败拨号不可能活到内核超时，而不是事后清理。

## Requirements

- **R1 转发 HTTP transport 拨号有界**：经节点与直连两个 `http.Transport` 的 `DialContext` 使用带 `Timeout` 的 `net.Dialer`（默认 5s），并补 `TLSHandshakeTimeout`（默认 10s）与 `ResponseHeaderTimeout`（默认 15s）。三项均可通过环境变量调整，非法值在启动时报错。
- **R2 CONNECT/SOCKS5 隧道拨号有界**：`prepareConnectTunnel` 的经节点拨号与 `prepareDirectConnectTunnel` 的直连拨号各自包裹 `context.WithTimeout`（默认 5s），超时按拨号失败处理，允许现有 `ConnectDialRetries` 换节点重试；总时长上限为 `(retries+1) × dialTimeout`。
- **R3 转发在途拨号闸门**：所有转发路径（transport 拨号、两种 CONNECT 拨号）共用一个在途拨号上限（默认 256）。槽位满时**不排队**，立即返回可重试错误，由现有路由/重试逻辑换节点或返回 503；槽位在拨号返回时无条件释放。
- **R4 特殊用途地址过滤**：订阅刷新入库时剔除字面量为特殊用途地址的节点（未指定、回环、私网、链路本地、CGNAT、组播、保留段），保留域名节点与公网 IP。过滤放在调度层而非解析 API，避免改变 `ParseGeneralSubscription` 的公共契约；被剔除数量以日志计数可见。
- **R5 运维兜底（文档化，不自动执行）**：在部署说明中给出 `net.ipv4.tcp_syn_retries=3` 与 `ss -K state syn-sent` 的使用条件、影响与回滚方式。不纳入代码改动。

## Acceptance Criteria

- [ ] AC1 `go build ./...`、`go vet ./...`、`go test ./internal/proxy/ ./internal/config/ ./internal/subscription/` 通过，`cmd/resin` 无新增失败。
- [ ] AC2 新增测试覆盖：transport 拨号在 fake outbound 永不返回时约 5s 失败；两种 CONNECT 拨号同样受 5s 约束；闸门满时立即返回可重试错误且并发槽位在成功/失败/cancel 后都归零；订阅解析剔除 `169.254.169.254`、`10.0.0.1`、`127.0.0.1`、`0.0.0.0`、`fd00::1` 而保留域名与公网 IP。
- [ ] AC3 现场验证：`curl -x 127.0.0.1:18095 http://10.255.255.1:81/` 在约 5s 内失败；并发 200 个黑洞请求时 `ss -tan state syn-sent | grep -c resin` 峰值不超过闸门值加 probe 稳态（约 25）。
- [ ] AC4 部署后 24h：SYN-SENT 采样峰值低于 300；Default 可路由数、可用节点数不低于部署前基线；无新增 502/530 比例。
- [ ] AC5 `RESIN_PROXY_*` 新配置在 `/api/system` 可见，且非法值启动失败信息明确。

## Out of Scope

- 不改 probe 调度、并发（128）、车道配比与既有速率门。
- 不自动修改内核参数，不做 netlink/SOCK_DIAG 主动清理。
- 不改 `tcp_syn_retries` 之外的网络栈行为（如 tw_reuse、conntrack）。
- 不改变已建立连接的转发语义；`ResponseHeaderTimeout=0` 可显式关闭。

## Risks & Rollback

- 5s 拨号上限会截断极少数慢速但可用的转发路径；可通过 `RESIN_PROXY_DIAL_TIMEOUT` 调大，无需改代码。
- `ResponseHeaderTimeout=15s` 会中断首字节超过 15s 的站点；置 0 关闭。
- 在途闸门默认 256；高并发场景可能提前返回 503，可调大或观察后关闭（设为 0 表示不限）。
- 回滚：还原 `transport.go`、`tunnel.go`、`forward.go`、`socks5.go`、`reverse.go`、`env.go`、`app_runtime.go`、`parser.go` 及新增配置；已部署则恢复旧二进制并重启。

## Progress

- 2026-12-08：现场取证（880 → 重启后 25，归属 resin，tcp_syn_retries=6/131s）；代码定位到转发 transport 与 CONNECT 两条无界拨号路径；GitHub 调研 sing-box/v2ray/proxy_pool 参数；创建任务并完成 PRD/design/implement。
- 2026-12-08：R1–R4 实现完成。新增 `DialLimiter` 与 `ErrDialSaturated`；transport 与 tunnel 拨号加 5s 上限、TLS/响应头超时；env 新增四个 `RESIN_PROXY_*` 并接线到 forward/reverse/socks5；特殊地址过滤改在 scheduler 的流式 emit 层。测试：proxy/config/subscription/topology/api/service/outbound 全绿；`go vet ./...` 通过。`cmd/resin` 的 `TestBootstrapRestoresChainModeBeforeWarmingOutbounds` 在 HEAD 基线同样失败，属既有问题，与本次改动无关。
- 2026-12-08 19:01 部署：旧二进制备份 `backups/resin-b51ae72-dirty-20261208`；新二进制 sha256 `271c0aee8253…`，MainPID 1205534；普通用户 `systemctl restart` 因 polkit 超时无效，需 `sudo -n systemctl restart`。端点 19:02:23 监听 18095。
- 2026-12-08 19:02–19:12 观察：SYN-SENT 采样 20 次，min 7 / max 29 / avg 17.4（部署前 62）；ESTAB 65→317；RSS 峰 1378MB，回落 586–851MB，未触 2G high；0 条 `DIAL_SATURATED`/`UPSTREAM_TIMEOUT`；本地与隧道入口均 302。过滤生效：node-harvester 订阅丢弃 968 个特殊地址节点（该订阅 total 119697，healthy 413）。

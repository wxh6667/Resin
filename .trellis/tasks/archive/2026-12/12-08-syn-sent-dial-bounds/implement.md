# 执行计划

## 前置

- 当前分支 `master`，工作树已有 18 个已修改文件（probe/config/subscription 等），本任务只触碰下列文件，不整理无关改动。
- 构建/测试前检查 `free -h` 的 available，保持约 2 GiB 主机余量；Go 构建并发默认即可。

## 步骤

### 1. 拨号闸门与错误语义

- [ ] 新增 `internal/proxy/dial_limiter.go`：`DialLimiter`、`NewDialLimiter`、`acquire`/`release`，nil 安全。
- [ ] `internal/proxy/errors.go`：新增 `ErrDialSaturated`（503，`DIAL_SATURATED`）与哨兵 `errDialSaturated`；`classifyUpstreamError` 开头特判哨兵。
- [ ] 新增 `internal/proxy/dial_limiter_test.go`：满即失败、成功/失败/cancel 后归零、nil 不限。

验证：`go test ./internal/proxy/ -run 'DialLimiter|Saturated'`

### 2. HTTP transport 有界拨号

- [ ] `internal/proxy/transport.go`：`OutboundTransportConfig` 增加 `DialTimeout`、`TLSHandshakeTimeout`、`ResponseHeaderTimeout`；`normalizeOutboundTransportConfig` 补默认；两个 transport 构造函数使用带 `Timeout` 的 `net.Dialer`、设置 TLS/响应头超时、接入 limiter。
- [ ] `newDirectHTTPTransport` 签名增加 limiter 参数；`forward.go`、`reverse.go` 调用点同步。
- [ ] `transport_test.go` 增加：fake outbound 阻塞时按配置的超时失败；limiter 满时返回 `errDialSaturated`。

验证：`go test ./internal/proxy/ -run 'Transport|DialTimeout'`

### 3. CONNECT/SOCKS5 隧道有界拨号

- [ ] `internal/proxy/tunnel.go`：`tunnelDeps` 增加 `dialTimeout`、`limiter`；两条拨号路径包 `context.WithTimeout`、取槽/放槽，release 在所有返回路径执行。
- [ ] `forward.go`、`socks5.go` 构造 deps 时注入配置与 limiter。
- [ ] `tunnel_test.go` 增加：假 outbound 阻塞时约 `dialTimeout` 失败；闸门满返回 `ErrDialSaturated` 且计入可重试换节点。

验证：`go test ./internal/proxy/ -run 'Tunnel|Connect'`

### 4. 配置与接线

- [ ] `internal/config/env.go`：新增四个 `RESIN_PROXY_*`，按 design 的校验规则报错；`internal/config/env_test.go` 补默认值与非法值。
- [ ] `internal/api/handler_system.go`：system info 暴露四个值。
- [ ] `cmd/resin/app_runtime.go`：创建共享 `DialLimiter`，注入 transport pool、forward、reverse、socks5。

验证：`go build ./... && go test ./internal/config/ ./internal/api/`

### 5. 订阅特殊地址过滤

- [ ] `internal/subscription/parser.go`：抽出 `parseSubscriptionContentUnfiltered`，外层包装 `filterUnroutableNodes`；`outboundHeader` 增加 `Server`；实现特殊用途地址判断与丢弃计数日志。
- [ ] `internal/subscription/parser_test.go`：覆盖内网、回环、链路本地、CGNAT、IPv6 ULA、域名保留、公网 IP 保留。

验证：`go test ./internal/subscription/ -run 'Unroutable|Special'`

### 6. 全量与现场验证

- [ ] `go build ./... && go vet ./... && go test ./internal/proxy/ ./internal/config/ ./internal/subscription/ ./internal/api/`
- [ ] 本地启动：`systemctl restart resin` 后 `curl -x 127.0.0.1:18095 http://10.255.255.1:81/` 应在约 5s 内失败。
- [ ] 并发压测：200 个黑洞请求并行，确认 `ss -tan state syn-sent | grep -c resin` 峰值 ≤ `maxInflight + 25`。
- [ ] 24h 观察：SYN-SENT 峰值 < 300，可路由/可用节点数不低于部署前基线。

### 7. 部署与回滚点

- [ ] 部署前备份二进制与配置到 `backups/`，记录 sha256 与部署前节点计数基线。
- [ ] 部署后保留旧二进制；异常时回滚二进制并 `systemctl restart resin`，无需回滚数据。
- [ ] 运维兜底（手动，需单独授权）：`sysctl -w net.ipv4.tcp_syn_retries=3`（单连接窗口 131s→约 15s）；应急 `ss -K state syn-sent`。写入部署说明，脚本不自动执行。

## Review gates

- 步骤 1-3 完成后跑一次 `trellis-check`：重点看 release 是否泄漏、错误分类是否把超时误判为节点失败。
- 步骤 4-5 完成后复核配置接线是否覆盖 forward/reverse/socks5 三个入口，解析过滤是否误伤域名节点。
- 全量验证通过后再部署；部署前把 PRD 的 AC 逐条对照实际产物。

## 回滚

代码回滚：`git checkout -- internal/proxy internal/config internal/subscription cmd/resin internal/api`（仅本任务文件）。部署回滚：恢复 `backups/` 中旧二进制并重启。新配置有默认值，回滚旧二进制时无需清理 `.env`。

## 执行记录（2026-12-08）

- 步骤 1-3 完成：`dial_limiter.go`、`ErrDialSaturated`、transport/tunnel 超时与闸门；新增 7 个测试。
- 步骤 4 完成：`env.go` 四项配置 + 校验、`handler_system.go` 暴露、`app_runtime.go` 共享 limiter 接线。
- 步骤 5 调整：过滤从 parser 公开入口移到 `subscription_scheduler.go` 的流式 emit，避免破坏 `ParseGeneralSubscription` 契约与 `streamURILines` 快路径；解析器只导出 `UnroutableServer`。
- 步骤 6 部分完成：`go build ./...`、`go vet ./...` 通过；proxy/config/subscription/topology/api/service/outbound 测试全绿；`cmd/resin` 仅剩 HEAD 基线同样失败的 `TestBootstrapRestoresChainModeBeforeWarmingOutbounds`。现场 curl/并发/24h 观察待部署后执行。
- 步骤 7 未执行：未部署、未改内核参数。

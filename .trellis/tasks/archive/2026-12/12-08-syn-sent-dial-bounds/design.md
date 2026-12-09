# 技术设计

## 边界与共享对象

转发数据面有两条独立的拨号路径，必须分别加界：

1. **HTTP 请求路径**：`ForwardProxy`/`ReverseProxy` → `http.Transport.RoundTrip` → `DialContext`。
2. **隧道路径**：`ForwardProxy.handleCONNECT` / `Socks5Inbound` → `prepareConnectTunnel` → `routed.Outbound.DialContext`；bypass 分支 → `prepareDirectConnectTunnel`。

两条路径共享同一个在途拨号上限。新增 `internal/proxy/dial_limiter.go`：

```go
type DialLimiter struct {
    slots chan struct{}
}

// NewDialLimiter returns nil when limit <= 0 (unlimited).
func NewDialLimiter(limit int) *DialLimiter
func (l *DialLimiter) acquire() bool   // 非阻塞；nil 返回 true
func (l *DialLimiter) release()        // nil 安全
```

`DialLimiter` 由 `app_runtime.go` 创建一次，注入 `OutboundTransportPool`、`ForwardProxy`、`ReverseProxy`、`Socks5Inbound`。`nil` 表示不限，测试与未接线路径保持旧行为。

## R1 转发 HTTP transport

`internal/proxy/transport.go`：

```go
type OutboundTransportConfig struct {
    MaxIdleConns          int
    MaxIdleConnsPerHost   int
    IdleConnTimeout       time.Duration
    DialTimeout           time.Duration // 默认 5s
    TLSHandshakeTimeout   time.Duration // 默认 10s
    ResponseHeaderTimeout time.Duration // 默认 15s；0 表示关闭
}
```

`normalizeOutboundTransportConfig` 规则：

- `DialTimeout <= 0` → 5s（拨号必须有界，零值不允许）。
- `TLSHandshakeTimeout <= 0` → 10s。
- `ResponseHeaderTimeout` 保持原值：`0` 合法（`http.Transport` 语义为不限），默认值由 env 层提供 15s。

两个构造函数统一：

- `newReusableOutboundTransport`（经节点）：`dialer := &net.Dialer{Timeout: p.config.DialTimeout, KeepAlive: 30 * time.Second}`；`DialContext` 先取槽，`defer release`，再调用 `ob.DialContext`。
- `newDirectHTTPTransport`（直连）：同样的 dialer 与取槽逻辑；函数签名增加 `limiter *DialLimiter` 参数，调用点 `forward.go`、`reverse.go` 传入各自实例。
- 两者都设置 `TLSHandshakeTimeout`、`ResponseHeaderTimeout`。

`http.Transport` 自带 `TLSHandshakeTimeout` 覆盖 TLS 阶段；`ResponseHeaderTimeout` 只约束响应头，不限制 body 流式传输。

## R2 CONNECT / SOCKS5 隧道拨号

`internal/proxy/tunnel.go` 的 `tunnelDeps` 增加：

```go
dialTimeout time.Duration
limiter     *DialLimiter
```

`prepareConnectTunnel` 的每次 attempt：

```go
if !deps.limiter.acquire() {
    return tunnelPrepareResult{proxyErr: ErrDialSaturated}
}
dialCtx, cancel := context.WithTimeout(ctx, deps.dialTimeout)
rawConn, err := routed.Outbound.DialContext(dialCtx, "tcp", M.ParseSocksaddr(target))
cancel()
deps.limiter.release()
```

`prepareDirectConnectTunnel` 相同。`release` 必须通过 `defer` 或上述分支保证成功/失败/cancel 都执行；实现时用局部函数包裹，避免 `continue` 跳过 release。

超时错误由现有 `classifyConnectError` 映射为 `ErrUpstreamTimeout`（504），`ConnectDialRetries` 仍可换节点；闸门满直接返回新错误 `ErrDialSaturated`（503，`X-Resin-Error: DIAL_SATURATED`），不走 `classifyConnectError`（该函数对未知错误返回 `UPSTREAM_CONNECT_FAILED`，语义不符）。

`forward.go:348` 与 `socks5.go:129` 构造 `tunnelDeps` 时填入 `p.dialTimeout`/`s.dialTimeout` 与共享 limiter。

## R3 在途闸门语义

- 非阻塞：取不到槽立即失败，绝不排队。排队会把延迟转移到请求上，且不能减少在途拨号数。
- 上限默认 256，`0` 表示关闭闸门。
- 槽位覆盖范围是"从发起 dial 到 dial 返回"，不覆盖后续 TLS 握手与数据转发；TLS 阶段由 `TLSHandshakeTimeout` 约束。
- transport 路径取槽失败返回哨兵 `errDialSaturated`；`classifyUpstreamError` 开头用 `errors.Is(err, errDialSaturated)` 特判为 `ErrDialSaturated`，因为 `http.Transport` 会把该错误包进 `*url.Error`。

## R4 特殊用途地址过滤

过滤放在**订阅刷新入库的调度层**，不放在解析 API。原因：`ParseGeneralSubscription` 也被 outbound 兼容测试等调用方当作通用解析器使用（测试里用 `127.0.0.1` 起本地监听验证协议线上格式），在解析器里过滤会改变其公共契约，也会漏掉大订阅走的 `streamURILines` 快路径。

`internal/subscription/parser.go` 只导出判定函数：

```go
func UnroutableServer(rawOptions json.RawMessage) bool
```

它读取 `server` 字段，仅当 `netip.ParseAddr(server)` 成功时判断；域名一律保留。

`internal/topology/subscription_scheduler.go` 在 `ParseGeneralSubscriptionStream` 的 emit 回调开头过滤：

```go
droppedUnroutable := 0
parsedCount, err := subscription.ParseGeneralSubscriptionStream(body, func(p subscription.ParsedNode) bool {
    if subscription.UnroutableServer(p.RawOptions) {
        droppedUnroutable++
        return true
    }
    ...
})
...
if droppedUnroutable > 0 {
    log.Printf("[scheduler] %s: dropped %d nodes with unroutable server address", sub.ID, droppedUnroutable)
}
```

`streamURILines` 与 `emitParsedNodes` 保持原签名，`stat.Parsed` 仍是解析计数（含被丢弃节点）。命中以下任一条件即剔除：

| 类别 | 判定 |
|---|---|
| 未指定 | `IsUnspecified()` 或 `0.0.0.0/8` |
| 回环 | `IsLoopback()` |
| 私网 | `IsPrivate()`（10/8、172.16/12、192.168/16、fc00::/7） |
| 链路本地 | `IsLinkLocalUnicast()`、`IsLinkLocalMulticast()`（含 169.254/16） |
| 组播/保留 | `IsMulticast()`、`IsInterfaceLocalMulticast()`、`240.0.0.0/4` |
| CGNAT | `100.64.0.0/10` |
| 基准测试/文档 | `192.0.0.0/24`、`198.18.0.0/15`、`2001:db8::/32` |

不使用 `IsGlobalUnicast()` 单独判断，因为它对 CGNAT 与部分保留段返回 true。

## 配置与接线

`internal/config/env.go` 新增并校验：

| 环境变量 | 默认 | 校验 |
|---|---|---|
| `RESIN_PROXY_DIAL_TIMEOUT` | 5s | `> 0` |
| `RESIN_PROXY_TLS_HANDSHAKE_TIMEOUT` | 10s | `> 0` |
| `RESIN_PROXY_RESPONSE_HEADER_TIMEOUT` | 15s | `>= 0`（0 关闭） |
| `RESIN_PROXY_MAX_INFLIGHT_DIALS` | 256 | `>= 0 && <= 100000` |

`cmd/resin/app_runtime.go`：构造 `proxy.NewDialLimiter(a.envCfg.ProxyMaxInflightDials)`，填入 `OutboundTransportConfig`、`ForwardProxyConfig`、`ReverseProxyConfig`、SOCKS5 配置。`internal/api/handler_system.go` 的 system info 增加四个字段。

## 兼容性

- 所有新配置有默认值，旧 `.env` 与 systemd 环境无需修改即可获得有界拨号。
- `OutboundTransportConfig{}` 零值在测试中仍会得到 5s/10s 拨号与 TLS 上限；`ResponseHeaderTimeout` 零值表示关闭，不影响既有测试。
- `DialLimiter` 为 nil 时行为与改造前一致，便于分步接线与回滚。
- 特殊地址过滤只在订阅解析层生效，已入库节点不受影响；下一轮订阅刷新自然收敛。

## 验证策略

- 单测用小超时（如 50ms）验证超时与释放，不依赖真实 5s 等待；默认值由 config 测试单独断言。
- fake outbound 的 `DialContext` 阻塞到 ctx.Done 或测试结束，用于断言 transport/tunnel 在超时后返回、槽位归零。
- 闸门测试覆盖：满时立即失败、失败与 cancel 后 release、nil limiter 不阻塞。
- 解析测试构造含 `169.254.169.254`、`10.0.0.1`、`100.64.1.1`、`127.0.0.1`、`fd00::1`、`example.com`、`1.1.1.1` 的订阅，断言只保留后两者。
- 现场验证见 PRD AC3；部署后观察 24h，采样 `ss -tan state syn-sent` 与节点可用数。

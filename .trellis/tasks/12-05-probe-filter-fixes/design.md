# 技术设计

## 范围

三处独立改动，都不改变平台可路由六条件、驱逐判定和调度间隔。

```
R1  netutil.OutboundHTTPOptions + probe.ExpectedStatusForURL + main.go fetcher
R2  probe.coarseProbe 生效条件
R3  main.go dialer 超时 + config 默认值 + probe 常量
```

## R1 明文目标校验

### 问题

延迟探测按 `latency_test_url` → `latency_fallback_urls` 顺序尝试，当前配置第三个是明文 `http://www.gstatic.com/generate_204`。明文请求没有 TLS 校验，任何能回 2xx 的服务器都会被当成探测成功。实测假 trojan 节点对 HTTPS 目标回 `http: server gave HTTP response to HTTPS client`，对明文目标回 200（真实 gstatic 是 204），67–88ms。

### 方案

`internal/netutil/outbound_http.go`：

- `OutboundHTTPOptions` 增加 `ExpectedStatus int`。非 0 时只接受这一个状态码，替代 `RequireStatusOK` / `Require2xx` 的状态判断；为 0 时行为不变。
- 状态校验处：`ExpectedStatus != 0` 且 `resp.StatusCode != ExpectedStatus` 时返回 `outbound fetch: unexpected status %d from %s, want %d`。

`internal/probe/manager.go`（或同包新文件）：

```go
// ExpectedStatusForURL returns the exact status a probe target must answer
// with, or 0 when any 2xx is acceptable. Only plain-HTTP targets can be
// answered by a server that is not a proxy, so only they need an exact match:
// gstatic's generate_204 endpoint answers 204, and a 200 means the node's own
// server replied.
func ExpectedStatusForURL(rawURL string) int {
	if strings.Contains(rawURL, "generate_204") {
		return http.StatusNoContent
	}
	return 0
}
```

`cmd/resin/main.go` 的探测 fetcher 传入 `ExpectedStatus: probe.ExpectedStatusForURL(url)`。

### 影响

- 假 trojan 节点三个 URL 全部失败，连续 5 次后熔断，进入协议节点退避（出口 4h、延迟按 `deadNodeBackoff`），不再占 10 分钟保活和 30 分钟出口重试。
- 出口探测（trace URL）、媒体探测、其他调用方不受影响：`ExpectedStatus` 为 0。
- R2 的 RTT fallback 保留：明文 204 成功仍写延迟样本。

## R2 粗筛覆盖 known-dead

### 问题

`coarseProbe` 的 `if !entry.IsCircuitOpen() || entry.LastEgressUpdate.Load() > 0 { return true }` 把 known-dead 节点整体豁免。known-dead 是复测最频繁的一类（30 分钟、高优先级、恢复车道），TCP 已死的节点每次仍花 15–18s 走完三个 URL。

### 方案

条件改为只豁免健康节点：

```go
if !entry.IsCircuitOpen() {
    return true
}
```

其余不变：UDP-only、缺 server/server_port、`dialContext == nil` 仍然直接放行；连续失败达到 `coarse_fail_open_every` 时放行一次完整探测并清零计数；`applyCoarseFailure` 仍只记录尝试时间和 `LastError`，不提交健康失败。

### 已知局限

粗筛用系统解析器解析 server 域名，完整探测用 sing-box 的 DoH 链。两者结果不一致时，粗筛可能多拦或漏拦；fail-open 保证不会永久拦死。IP 直连的节点不受影响。

## R3 粗筛超时跟随配置

### 问题

`main.go` 的 `(&net.Dialer{Timeout: 2 * time.Second}).DialContext` 让 `coarse_dial_timeout` 配置失效，且 2s 短于完整探测的服务器连接超时（sing-box `TCPConnectTimeout` 5s）。直连 1–5s 才连上的慢节点会被粗筛拦掉，而完整探测会放它们通过。

### 方案

- `cmd/resin/main.go`：`DialContext: (&net.Dialer{}).DialContext`，超时只由 `coarseProbe` 里的 `context.WithTimeout(..., m.coarseDialTimeout())` 控制。
- `internal/config/runtime.go`：`CoarseDialTimeout` 默认值 3s → 5s，`NewDefaultRuntimeConfig` 与 `Normalize` 两处。
- `internal/probe/manager.go`：`coarseDialTimeout` 常量 3s → 5s，注释同步。

### 部署注意

线上 `system_config` 里持久化的 `coarse_dial_timeout` 是 `"3s"`，`Normalize` 只在 ≤0 时兜底，所以新默认值不会自动生效。部署时需要把运行时配置更新为 5s（部署不在本任务范围）。

## 测试

| 包 | 用例 |
|---|---|
| `internal/netutil` | `ExpectedStatus=204`：204 通过，200 报错；`ExpectedStatus=0` 时 `Require2xx` 行为不变 |
| `internal/probe` | `ExpectedStatusForURL`：明文与 HTTPS 的 `generate_204` 返回 204，trace URL 与其他 URL 返回 0 |
| `internal/probe` | known-dead（熔断 + 有过出口）TCP 失败：fetcher 不被调用、`FailureCount` 不变、`CoarseFails` 为 1、尝试时间被记录；健康节点仍豁免；fail-open 仍生效 |
| `internal/config` | 默认 `CoarseDialTimeout` 为 5s；`Normalize` 在 ≤0 时填 5s |

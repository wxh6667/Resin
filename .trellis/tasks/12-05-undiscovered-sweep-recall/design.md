# 技术设计

## R1 粗筛结果复用

### 状态

`internal/node/entry.go` 的 `NodeEntry` 增加运行时字段（不持久化）：

```go
// coarseFailedAt is the unix-nano time of the last failed coarse TCP dial.
// A sibling probe task (latency / authority / egress) of the same node reuses
// it for a short window instead of dialing the same endpoint again.
coarseFailedAt atomic.Int64
```

方法：`MarkCoarseFailedAt(ns int64)`、`CoarseFailedAt() int64`。

### 逻辑

`internal/probe/manager.go`：

```go
const coarseReuseWindow = 120 * time.Second
```

`coarseProbe` 在现有豁免（`dialContext == nil`、UDP-only、缺 server/port、非熔断、fail-open）之后、拨号之前：

```go
if last := entry.CoarseFailedAt(); last > 0 && time.Since(time.Unix(0, last)) < coarseReuseWindow {
    return false // a sibling task already dialed this endpoint moments ago
}
```

拨号结果处理：

- 失败且 `errors.As(err, &dnsErr)`（`*net.DNSError`）：`return true`，不计数、不写复用标记（R3）。
- 其他失败：`entry.NoteCoarseFailure()`，`entry.MarkCoarseFailedAt(time.Now().UnixNano())`，`return false`。
- 成功：`entry.ResetCoarseFails()`，`entry.MarkCoarseFailedAt(0)`，`return true`。

`executeTask` 不变：粗筛返回 false 仍走 `applyCoarseFailure`，记录该任务类型的尝试时间与 `LastError`。复用路径不调用 `NoteCoarseFailure`，所以 fail-open 仍按真实拨号次数计数。

### 效果

未成功节点每轮扫描的 3 个任务（latency / authority / egress）只有第一个拨号；known-dead 每 30 分钟的 latency + authority 也只拨号一次。

## R2 车道配比

`allocateLaneWorkers`：recovery 45% / maintenance 15% / bulk 取余量（约 40%），保留现有的最小 1 个 worker 与低并发兜底逻辑。128 并发下为 57 / 19 / 52。

容量核算（48h 扫描 104 万未成功 http/socks）：粗筛拨号 104 万 × 约 4.4s ≈ 460 万 worker 秒；TCP 可达节点（14%）的完整探测 3 个任务 × 14.6 万 × 约 8s ≈ 350 万 worker 秒；合计约 810 万 worker 秒，51 个 worker 约 44h 一轮。

## R3 粗筛 DNS 错误放行

见 R1。系统解析器解析 server 域名失败（`no such host`、解析超时）时，完整探测仍会用 sing-box 的 DoH 链再试，粗筛不应替它下结论。

## R4 运行时配置

部署时 PATCH `/api/v1/system/config`：

```json
{"dead_probe_max_interval": "48h", "egress_retry_interval_slow": "48h"}
```

影响面：`dead_probe_max_interval` 同时是 known-dead 出口退避与协议节点延迟退避的上限，48h 下这两类的探测量都很小（known-dead 约 1500 个、协议节点约 12 万个）。

## 测试

| 包 | 用例 |
|---|---|
| `internal/node` | `MarkCoarseFailedAt` / `CoarseFailedAt` 读写 |
| `internal/probe` | 同节点 120s 内第二个任务不再拨号、`CoarseFails` 不增加、尝试时间仍记录；超过窗口后重新拨号；拨号成功后标记清除；DNS 错误放行且不计数；`allocateLaneWorkers` 新配比 |

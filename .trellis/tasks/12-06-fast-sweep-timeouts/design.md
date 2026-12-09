# 技术设计

## R1 粗筛超时阶梯

### 状态

`internal/node/entry.go` 的 `NodeEntry` 增加运行时字段（不持久化）：

```go
// coarseShortTimedOut marks that the last coarse dial failed under the short
// timeout. The next scheduled attempt uses the long timeout to catch slow or
// flaky endpoints. Runtime-only; not persisted.
coarseShortTimedOut atomic.Bool
```

方法：`MarkCoarseShortTimedOut(v bool)`、`CoarseShortTimedOut() bool`。

### 配置

`internal/config/runtime.go` 增加 `CoarseDialTimeoutShort Duration`（json `coarse_dial_timeout_short`），默认 2s，`Normalize` ≤0 兜底 2s。`ProbeConfig` 增加 `CoarseDialTimeoutShort func() time.Duration`，`main.go` 接线。

### 逻辑

`coarseProbe` 现有豁免与 fail-open、复用判断之后，选择超时：

```go
timeout := m.coarseDialTimeoutShort()
if entry.LastEgressUpdate.Load() > 0 || entry.CoarseShortTimedOut() {
    timeout = m.coarseDialTimeout() // known-dead 或上轮短超时失败 → 长超时
}
```

拨号结果：
- 成功：`ResetCoarseFails()`、`MarkCoarseFailedAt(0)`、`MarkCoarseShortTimedOut(false)`。
- DNS 错误 / 本地资源错误（R3）：放行，不计数、不写标记、不清 short 标记。
- 其他失败：`NoteCoarseFailure()`、`MarkCoarseFailedAt(now)`；若 short 标记尚未置位则 `MarkCoarseShortTimedOut(true)`（首次短超时失败升级到长超时）；已置位则保持（长超时失败不回落）。

效果：未成功节点第一轮 2s；一旦短超时失败，**持续用 5s 直到某次拨号成功**才回到 2s。known-dead 始终 5s。这样确认黑洞的死节点只付一次 2s 成本，之后每轮 5s，而不是 2s/5s 交替（复核指出交替会把平均粗筛抬到 3.5s、周期抬到约 21h）。跨轮重试天然满足"间隔 ≥1s、不背靠背"。

## R2 完整探测总预算

### 配置

`RuntimeConfig` 增加 `ProbeTotalBudget Duration`（json `probe_total_budget`），默认 10s，`Normalize` ≤0 兜底 10s。`ProbeConfig` 增加 `ProbeTotalBudget func() time.Duration`，`main.go` 接线。

### 逻辑

`performLatencyProbe` 开头（仅对未成功节点生效）：

```go
var deadline time.Time
if entry.LastEgressUpdate.Load() == 0 {
    if b := m.probeTotalBudget(); b > 0 {
        deadline = time.Now().Add(b)
    }
}
```

在 URL 循环与 samples 循环的每次迭代前检查 `!deadline.IsZero() && time.Now().After(deadline)`，超预算则 break 出全部循环，按现有失败路径记录（`lastErr` 为最后一次错误；若一次都没跑则用 `fmt.Errorf("probe budget exceeded")`）。

不改变 URL 顺序、fallback、204 校验、samples 多数决。known-dead 与健康节点无预算限制。

### 为什么不是首 URL 即止

校准：5 个可用节点里 4 个靠 fallback 成功。首 URL 即止丢 80% 召回。总预算保留全部 URL，只切掉尾部慢尝试（p99=18s → 10s）。

## R3 本地资源失败 fail-open

`coarseProbe` 拨号失败分支，在 DNS 判断旁增加：

```go
if errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.EMFILE) ||
    errors.Is(err, syscall.ENFILE) || errors.Is(err, syscall.ENOBUFS) {
    return true
}
```

不计数、不写复用标记。依据 naabu `isLocalExhaustion`。

## 测试

| 包 | 用例 |
|---|---|
| `internal/node` | `coarseShortTimedOut` 读写 |
| `internal/config` | 两个新配置默认值与 Normalize |
| `internal/probe` | 未成功节点首轮短超时、次轮长超时；known-dead 始终长超时；成功后清标记；总预算截断（构造慢 fetcher，验证超预算停止且按失败记录）；本地资源错误放行不计数 |

## 部署注意

新增两个运行时配置项有默认值，PATCH 非必需；如需调优可 PATCH `coarse_dial_timeout_short` / `probe_total_budget`。

# 技术设计

## R2 僵尸节点修复（新增代码，工作区未覆盖）

### 问题链

```
HTTPS 穿透失败 → fallback http://www.gstatic.com/generate_204 成功
→ performLatencyProbe: successes=1, latencies=[] (result.Latency=0)
→ f.Result=&true, f.Latency=nil
→ ApplyFeedback: 解除熔断，但 LatencyTable 不写入
→ HasLatency()=false → evaluateNode 条件 6 失败 → 永不可路由
→ 同时 egress trace (https cloudflare) 也失败 → 无出口 IP → 条件 4 失败
→ 节点以 healthy 10min 间隔被反复保活，零进展
```

### 方案 A：RTT fallback 延迟样本

**改动位置**：`internal/netutil/outbound_http.go` HTTPGetViaOutbound

当前仅在 `TLSHandshakeDone` 回调中写 latency。增加：当整个请求完成且 `latency.Load()==0` 时，用 `requestDone.Sub(requestStart)` 作为 fallback RTT 写入 `result.Latency`。

```go
// 在 resp.Body.Close() 之后、return 之前：
if latency.Load() == 0 && !requestStart.IsZero() {
    rtt := time.Since(requestStart)
    if rtt > 0 {
        latency.Store(int64(rtt))
    }
}
```

需要在 `client.Do(req)` 之前记录 `requestStart := time.Now()`。

**影响范围**：所有通过 HTTPGetViaOutbound 的探测（latency/egress/authority/media）。对已有 TLS 握手样本的节点无影响（latency.Load()!=0 时跳过）。对明文 fallback 成功的节点，RTT 包含 TCP 建连 + 请求往返，精度低于纯 TLS 握手但量级正确（同数量级），TD-EWMA 会平滑。

**不改 performLatencyProbe**：它已经正确处理 `result.Latency > 0` → 写入 f.Latency。上游补了 RTT 后自然流通。

### 方案 C：无出口存活节点 trace 加速

**改动位置**：`internal/probe/manager.go` scanEgress

当前逻辑：circuit-open + protocol + !hasEgress → `egressRetryInterval`(4h)。
新增分支：**circuit-closed + !hasEgress** → 也用较短间隔（30min，与 knownDeadProbeInterval 对齐），而非默认 maxEgressTestInterval(48h)。

理由：这些节点已被证明能走明文（健康），缺的只是出口 IP。48h 重试太慢；30min 让它们在 1–2 个周期内有机会补齐 trace。一旦 trace 成功获得出口 IP，立即满足全部可路由条件。

```go
// scanEgress 中，interval 计算后、due 检查前：
if !entry.IsCircuitOpen() && !hasEgress {
    if interval > m.knownDeadProbeInterval() {
        interval = m.knownDeadProbeInterval()
    }
}
```

注意：这不影响已有出口的健康节点（它们走正常 48h egress 刷新）。只加速"健康但无出口"的过渡态。

### 测试

- `internal/netutil/outbound_http_test.go`：新增用例验证明文 HTTP 请求返回非零 Latency（RTT fallback）；HTTPS 请求仍返回 TLS 握手延迟（不被 RTT 覆盖）。
- `internal/probe/manager_test.go`：新增用例验证 circuit-closed + no-egress 节点的 egress 扫描间隔被缩短到 knownDeadProbeInterval。
- 现有测试不应回归（RTT fallback 只在 latency==0 时触发）。

## R1 部署（无新代码）

工作区 1326 行改动已完整，build+test 通过。部署步骤：
1. 确认主机内存余量 ≥2GiB。
2. `go build -trimpath -tags "with_quic with_wireguard with_grpc with_utls" -o /dData/resin/bin/resin ./cmd/resin`（与 Dockerfile 一致）。
3. 备份旧二进制到 backups/。
4. `systemctl restart resin`（需用户授权）。
5. 观察 journalctl 验证 AC2/AC3/AC4。

## R4 restore-evicted（延后）

P0 稳定 24h 后，调 `POST /api/v1/subscriptions/{id}/actions/restore-evicted-nodes`。观察池增量与内存。收益不确定，单独决策。

## 不变量

- 平台可路由六条件不变。
- 熔断/恢复反馈语义不变（Result=true 清零，连续失败≥阈值熔断）。
- 驱逐仅限 outbound build 错误（工作区已修）。
- TD-EWMA 衰减窗口、P2C 评分逻辑不变。
- 探测车道配额比例不变（60/20/20）。
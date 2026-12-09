# 执行计划

## 阶段 1：R1 明文目标校验

1. `internal/netutil/outbound_http.go`
   - `OutboundHTTPOptions` 增加 `ExpectedStatus int`；状态校验处非 0 时只接受该状态码，为 0 时保持现有 `RequireStatusOK` / `Require2xx` 逻辑。
2. `internal/probe/manager.go`（或同包新文件）
   - 新增导出函数 `ExpectedStatusForURL(rawURL string) int`：URL 含 `generate_204` 返回 `http.StatusNoContent`，否则 0。
3. `cmd/resin/main.go`
   - 探测 fetcher 的 `OutboundHTTPOptions` 增加 `ExpectedStatus: probe.ExpectedStatusForURL(url)`。
4. 测试
   - `internal/netutil/outbound_http_test.go`：`ExpectedStatus=204` 时 204 通过、200 报错；为 0 时行为不变。
   - `internal/probe/manager_test.go`：`ExpectedStatusForURL` 的返回值。

## 阶段 2：R2 粗筛覆盖 known-dead

1. `internal/probe/manager.go` `coarseProbe`
   - 豁免条件由 `!entry.IsCircuitOpen() || entry.LastEgressUpdate.Load() > 0` 改为 `!entry.IsCircuitOpen()`；更新函数注释。
   - `applyCoarseFailure`、fail-open、UDP-only 与缺 server/port 的豁免不动。
2. 测试
   - `internal/probe/manager_test.go`：新增 known-dead（`CircuitOpenSince` 非 0 且 `LastEgressUpdate` 非 0）TCP 失败被拦截的用例，断言 fetcher 未调用、`FailureCount` 不变、`CoarseFails` 为 1、尝试时间已记录。
   - 现有健康节点豁免、fail-open、UDP-only 用例保持通过。

## 阶段 3：R3 粗筛超时

1. `cmd/resin/main.go`：`DialContext` 改为 `(&net.Dialer{}).DialContext`，注释说明超时由 `coarse_dial_timeout` 控制。
2. `internal/config/runtime.go`：`CoarseDialTimeout` 默认 3s → 5s（`NewDefaultRuntimeConfig` 与 `Normalize`）。
3. `internal/probe/manager.go`：`coarseDialTimeout` 常量 3s → 5s，注释同步。
4. 测试：默认值为 5s；`Normalize` 在 ≤0 时填 5s（没有现成测试文件时新建 `internal/config/runtime_test.go`）。

## 验证

```bash
go build ./...
go vet ./internal/netutil/ ./internal/probe/ ./internal/config/ ./cmd/resin/
go test ./internal/netutil/ ./internal/probe/ ./internal/config/ ./cmd/resin/
```

对照 AC1、AC2。AC3 需要部署后观察，部署不在本任务范围；部署时还要把运行时配置 `coarse_dial_timeout` 从持久化的 3s 更新为 5s。

## 回滚

还原三个阶段的代码改动即可；未部署，无需回滚二进制。

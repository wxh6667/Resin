# 执行计划

## 阶段 1：代码

1. `internal/node/entry.go`：`coarseShortTimedOut atomic.Bool` + 读写方法。
2. `internal/config/runtime.go`：`CoarseDialTimeoutShort`（默认 2s）、`ProbeTotalBudget`（默认 10s），含 Normalize。
3. `internal/probe/manager.go`：
   - `ProbeConfig` 增加两个 func 字段与对应 getter；常量 `coarseDialTimeoutShort = 2s`、`probeTotalBudget = 10s`。
   - `coarseProbe`：超时阶梯选择 + 本地资源错误放行 + 标记维护。
   - `performLatencyProbe`：未成功节点的总预算截断。
4. `cmd/resin/main.go`：接线两个新配置。
5. 测试按 design.md 表格补齐。

## 阶段 2：验证

```bash
go build ./...
go vet ./internal/node/ ./internal/probe/ ./internal/config/
go test ./internal/node/ ./internal/probe/ ./internal/config/ ./internal/netutil/
```

`cmd/resin` 的 `TestBootstrapRestoresChainModeBeforeWarmingOutbounds` 是 HEAD 既有失败，不修。

## 阶段 3：部署（需用户授权重启）

1. 备份二进制到 `backups/`。
2. 生产 tag 构建、替换、`sudo systemctl stop/start resin`（watchdog 先停后启）。
3. 观察 24–48h，对照 AC3/AC4。采样器 `/tmp/resin-observe-recall.sh`。

## 回滚

还原代码；已部署则恢复旧二进制并重启。新配置项有默认值，无需回滚配置。

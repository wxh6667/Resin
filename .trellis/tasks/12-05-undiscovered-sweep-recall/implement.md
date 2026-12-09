# 执行计划

## 阶段 1：代码

1. `internal/node/entry.go`
   - `NodeEntry` 增加 `coarseFailedAt atomic.Int64` 与 `MarkCoarseFailedAt(ns int64)`、`CoarseFailedAt() int64`，注释说明用途；不持久化。
2. `internal/probe/manager.go`
   - 新增常量 `coarseReuseWindow = 120 * time.Second`。
   - `coarseProbe`：豁免检查之后、拨号之前加复用判断；拨号失败区分 DNS 错误（放行）与连接错误（计数 + 写标记）；成功时清零计数并清除标记。
   - `allocateLaneWorkers`：recovery 45% / maintenance 15% / bulk 40%。
3. 测试
   - `internal/node/entry_test.go`：标记读写。
   - `internal/probe/manager_test.go`：复用、窗口过期、成功清除、DNS 放行、新配比。

## 阶段 2：验证

```bash
go build ./...
go vet ./internal/node/ ./internal/probe/
go test ./internal/node/ ./internal/probe/ ./internal/netutil/ ./internal/config/
```

## 阶段 3：部署（需用户授权重启）

1. 备份 `/dData/resin/bin/resin` 到 `backups/`。
2. 按 Dockerfile 相同 tag 构建到 staging，替换二进制。
3. PATCH `/api/v1/system/config`：`dead_probe_max_interval=48h`、`egress_retry_interval_slow=48h`。
4. `sudo systemctl stop resin` → 替换 → `sudo systemctl start resin`（watchdog 先停后启）。
5. 观察 48h，对照 AC3、AC4。

## 回滚

还原代码与两处运行时配置；已部署则恢复旧二进制并重启。

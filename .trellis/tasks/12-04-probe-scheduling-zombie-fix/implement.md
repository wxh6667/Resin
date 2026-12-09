# 执行计划

## 阶段 1：R2 代码（本轮）

1. `internal/netutil/outbound_http.go`
   - `HTTPGetViaOutbound` 记录 requestStart；请求成功且无 TLS 握手样本时用 RTT 作为 Latency fallback。
2. `internal/probe/manager.go` `scanEgress`
   - 未熔断且无出口 IP 的节点，egress 重试间隔上限收紧到 `knownDeadProbeInterval`（30min）。
3. 测试
   - `internal/netutil/outbound_http_test.go`：明文 HTTP 返回非零 Latency；HTTPS 仍返回 TLS 握手延迟。
   - `internal/probe/manager_test.go`：circuit-closed + no-egress 节点 egress 扫描间隔被缩短。
4. 验证：`go build ./...` + `go test ./internal/netutil/ ./internal/probe/`。

## 阶段 2：R1 部署（需用户授权重启）

1. 检查主机内存余量 ≥2GiB。
2. 备份旧二进制到 `backups/`。
3. 按 Dockerfile 相同 tag 构建到 `/dData/resin/bin/resin`。
4. `systemctl restart resin`，观察 journalctl。

## 阶段 3：R3 观察（部署后 1–2h）

对照 AC2（驱逐<10/h）、AC3（≥80% 僵尸获得延迟）、AC4（可路由 +10%）。

## 阶段 4：R4（24h 后单独决策）

restore-evicted-nodes。

## 回滚

旧二进制备份 + `systemctl restart resin`。

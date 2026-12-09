# 上游合并评估报告（upstream/Resin master → 本地 master）

日期：2026-12-09。评估分支：`sync/upstream-20261209`（提交 `d6d35d8`），基于 `master`（`21fb486`）。
主工作树未受影响：本地 18 个未提交改动保持原样；评估全程在 `/tmp/resin-upstream-sync` 独立 worktree 进行。

## 上游新增提交（2 个）

| 提交 | 内容 | 规模 |
| --- | --- | --- |
| `4f3c653` | fix(probe): retain relay identity before target TLS handshake | 3 文件 +219 |
| `806e9f6` | feat(subscriptions): add default routing opt-out | 28 文件 +776/-236 |

注：`git diff HEAD..upstream/master` 显示的 130 文件/-9474 是两侧分叉净差异（上游不含本地 12 个提交新增的 sync 页/ASN/verified 等功能），不是上游提交删除了这些功能。merge 实测本地功能全部保留。

## 合并冲突（仅 3 个文件，均可解）

1. `internal/service/control_plane_subscription.go` — `SubscriptionResponse`：本地新增 `circuit_open_count`/`measured_node_count`/`avg_latency_ms`，上游新增 `default_routing_disabled`。解决：字段并集。
2. `internal/state/migrate.go` — 双方都把版本 11 分配给不同迁移。**关键**：生产库已应用 `000011_platforms_asn_filter`（version=11），若沿用上游 11 号会跳过 default_routing 迁移导致缺列。解决：上游迁移文件与常量重编号为 `000012`/`stateVersionSubscriptionDefaultRouting=12`。
3. `DESIGN.md` — 订阅字段清单两处。解决：并集。

## 连带修正（合并引入的测试问题）

- `internal/state/chain_test.go`、`default_routing_test.go` 硬编码 `000011_subscription_default_routing` 路径 → 改为 `000012`。
- `default_routing_test.go` 回滚序列需补 `000011_platforms_asn_filter.down.sql`，否则重放迁移时报 `duplicate column name: exclude_hosting`。

## 验证结果

- `go build -trimpath -tags "with_quic with_wireguard with_grpc with_utls" ./cmd/resin`：通过。
- `go test ./internal/state/... ./internal/subscription/... ./internal/api/... ./internal/service/... ./internal/topology/... ./internal/node/... ./internal/proxy/...`：全部 ok。

## 结论与建议

- **合并可行**，工作量小（3 处冲突 + 2 处测试引用 + 1 处回滚序列修正），已验证编译与测试。
- 落地方式：将 `sync/upstream-20261209` 合入 `master` 即可；合并提交已在分支上。
- 注意事项：合入后生产库会自动执行 `000012_subscription_default_routing`（为 subscriptions 表加 `default_routing_disabled` 列，默认 0，行为不变）；属低风险 DDL，但按项目规则，合入 master/部署生产前需你确认。
- 分支保留：`sync/upstream-20261209`；worktree 已清理。主工作树与未提交改动未受任何影响。

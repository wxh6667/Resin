# 探测子系统优化计划

状态：P1、P2 与 P3 媒体解锁标签已完成；吞吐采样未实施。

## 背景

对照 subs-check 的检测实现后确认：Resin 的探测底座（逐域 TD-EWMA、被动流量反馈、熔断、结构哈希去重、持久化）更强，不应照搬其 per-node watchdog、总限速与媒体检测。真正需要修的是"探测目标失败被当成节点死亡"等误杀问题。

## P1 正确性修复（已完成）

- [x] 出口探测失败与健康判定解耦：仅携带明确线路归因的错误才计入失败；Cloudflare 被出口屏蔽不再熔断节点。
- [x] 延迟探测支持有序备用 URL：主目标失败后按 `latency_fallback_urls` 依次尝试，全部失败才记一次失败。
- [x] 探测统一要求 2xx，响应体上限 256 KiB；非 2xx 或超大响应不再算"活"。
- [x] `latency_probe_samples` 多采样取中位数；默认 1（保持原行为），最大 5；多数样本成功才算探测成功。
- [x] 运行时配置热更新与旧配置兼容：新增字段在旧 `system_config` 加载时补默认值。
- [x] WebUI 系统设置页支持备用 URL 与采样次数。
- [x] 单元/回归测试覆盖：备用目标成功、全部目标失败、中位数、多数规则、出口失败不计健康、2xx 与 body 上限。

关键文件：

- `internal/config/runtime.go`、`internal/service/control_plane_system.go`
- `internal/probe/manager.go`
- `internal/netutil/outbound_http.go`
- `cmd/resin/main.go`
- `webui/src/features/systemConfig/`

验收：`go test -p 4 ./...` 与 `webui` 构建通过；新增配置项可通过 `PATCH /api/v1/system/config` 与 WebUI 修改。

## P2 信号质量与运营

- [x] 出口 IP 新鲜度：出口 IP 变化后的 2 小时内，复测间隔缩短为 `max(5m, min(1h, interval/2))`；状态仅内存保存，重启后恢复常规间隔。
- [x] 订阅健康度：`SubscriptionResponse` 新增 `circuit_open_count`、`measured_node_count`、`avg_latency_ms`；WebUI 订阅列表展示健康度徽章与详情 tooltip；后台每 10 分钟聚合，节点数 ≥20 且健康率 <20% 时告警（每订阅每小时最多一次）。
- [x] 权威域名轮询：新增独立权威探测任务，按 `latency_authorities` 全局轮换；内置域名映射可靠路径，自定义域名回退根路径；失败只推进权威尝试时间，不计健康失败，也不推迟常规探测。

## P3 媒体解锁标签（已完成）与吞吐采样（未实施）

- [x] 媒体解锁标签：`internal/media` 提供 openai/netflix/disney/youtube/claude/tiktok/spotify 检测器；`ProbeManager` 按 `max_media_probe_interval` 调度；标签存节点内存快照并通过 Node API 的 `media_tags`/`media_updated_at` 暴露；WebUI 节点列表与详情展示；默认 `media_check=false`，在系统设置中开启。
- [ ] 吞吐采样（下载速度）与基于吞吐的评分/过滤：需新增下载 URL、字节上限、总带宽限速、评分模型与 UI；按用户决定暂不实施。

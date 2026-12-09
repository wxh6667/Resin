# 固化构建 tags 并同步部署与上游合并

## Goal

把 resin 的 Go 构建 tags 收敛到一个可执行的单一来源，避免本机重建时手敲命令漏 tag；随后用该入口重建并同步到 `/dData/resin` 部署，推送构建收敛相关改动到 `origin/master`，并在不触碰本地未提交改动的前提下，于独立 worktree 评估上游 `upstream/Resin` 的合并可行性。

## Requirements

- R1 构建入口：新增 `Makefile`，用变量定义四个必需 tags（`with_quic with_wireguard with_grpc with_utls`），`make build` 一次完成 webui 构建 + Go 二进制构建；提供 `make print-tags` 供 CI 引用。README 两份的构建说明改为 `make build`，并保留「漏 tag 会导致 hysteria2 节点报 `QUIC is not included in this build`」的告警。
- R2 构建一致性：`Dockerfile` 与 `.github/workflows/release.yml` 不新增第二套事实来源。CI 通过 `make -s print-tags` 取基础 tags，再追加其特有 tags（`with_embedded_tor with_naive_outbound`）；Dockerfile 保持写死但注释指向 Makefile 变量。
- R3 部署同步：用 `make build` 重建，备份现有 `/dData/resin/bin/resin` 到 `/dData/resin/backups/bin-<YYYYMMDD-HHMM>`，替换并 `systemctl restart resin.service`。
- R4 部署验收：节点 API 中 `Sydney-hy2`/`Sydney-02-hy2` 的 `last_error` 为空、`failure_count=0`；带凭据经 proxy 访问目标站点返回 200；二进制 `strings` 可见四个 tags。
- R5 推送：只提交并推送构建收敛相关文件（Makefile、README、CI、Dockerfile 注释）。**其余 18 个未提交改动不提交、不修改、不 stash。**
- R6 上游评估：在独立 `git worktree` 中基于 `master` 创建分支并合并 `upstream/master`，产出冲突清单与可编译性结论；主工作树及其未提交改动保持原样。合并结果不直接进入 `master`，先交由用户决定。

## Constraints

- 不得使用 `reset --hard`、force push、已推送历史改写。
- 备份目录只增不删；不覆盖既有 `backups/bin-20261208-1020`。
- 部署前检查 `MemAvailable`，低于约 2 GiB 余量时先释放临时资源。
- 上游合并验证不推送、不合并进 master。
- 提交推送前确认远端为 `origin`（github.com/wxh6667/Resin）。

## Acceptance Criteria

- [ ] `make -s print-tags` 输出四个 tags；`make build` 产出可运行的 `bin/resin`。
- [ ] `grep -rn "with_quic"` 在仓库中只剩 Makefile 作为本地构建来源，README/CI 引用它（Dockerfile 为注释指向）。
- [ ] `/dData/resin/bin/resin` 已更新，备份存在，`resin.service` active。
- [ ] 节点 API 与代理实测通过（R4）。
- [ ] `origin/master` 收到构建收敛提交，工作树其余改动状态与执行前一致。
- [ ] 独立 worktree 产出上游合并冲突报告；主工作树 `git status` 与执行前一致；临时 worktree 已移除或保留路径已报告。

## Notes

- 本地未提交改动：18 个文件、+2373/-112，另有未跟踪 `internal/probe/ratelimit.go` 等。
- `upstream/master` 领先 2 个提交（`806e9f6`、`4f3c653`），是 130 文件、-9474 行的重构，删除了本地新增的 sync 页/ASN/verified 上传等功能，与本地 17 个脏文件重叠。

# 设计：固化构建 tags 并同步部署与上游合并

## 1. 构建入口单一来源

新增仓库根目录 `Makefile`：

```make
GO         ?= go
BUILD_TAGS ?= with_quic with_wireguard with_grpc with_utls
VERSION    ?= dev
GIT_COMMIT ?= $(shell git rev-parse --short=8 HEAD 2>/dev/null || echo unknown)
BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS    := -s -w \
  -X github.com/Resinat/Resin/internal/buildinfo.Version=$(VERSION) \
  -X github.com/Resinat/Resin/internal/buildinfo.GitCommit=$(GIT_COMMIT) \
  -X github.com/Resinat/Resin/internal/buildinfo.BuildTime=$(BUILD_TIME)
OUT        ?= bin/resin

.PHONY: build webui print-tags clean

build: webui
	CGO_ENABLED=0 $(GO) build -trimpath -tags "$(BUILD_TAGS)" \
	  -ldflags "$(LDFLAGS)" -o $(OUT) ./cmd/resin

webui: webui/node_modules webui/dist/index.html

webui/node_modules: webui/package-lock.json
	cd webui && npm ci

webui/dist/index.html: webui/node_modules
	cd webui && npm run build

print-tags:
	@echo $(BUILD_TAGS)
```

取舍：

- `BUILD_TAGS` 可被命令行覆盖（`make build BUILD_TAGS=...`），但默认值即正确集合，不鼓励覆盖。
- 不把 `with_embedded_tor with_naive_outbound` 放进默认值：发行版 CI 才需要，本地运行不需要，混入会放大依赖和构建时间。
- `webui/dist` 被 `go:embed` 引用且不入库，因此 `build` 必须先构建前端；用文件依赖避免每次 `npm ci`。
- 产物落在 `bin/resin`（仓库内被 `.gitignore` 覆盖的路径是 `/resin`，`bin/` 需确认；若 bin 不被忽略则用 `build/resin` 并加入忽略，实施时确认）。

## 2. 其他入口的引用方式

| 入口 | 处理 |
| --- | --- |
| `README.md` / `README.zh-CN.md` | 构建示例改为 `make build`，保留“必须带四个 tags”的告警与手动命令附录 |
| `.github/workflows/release.yml` | `TAGS="$(make -s print-tags) with_embedded_tor with_naive_outbound"`，消除写死字符串 |
| `Dockerfile` | 保留写死值（容器内无 make/不同上下文），加注释「与 Makefile 的 BUILD_TAGS 保持一致」 |

`grep` 验收：本地构建路径只剩 Makefile 是事实来源；Dockerfile 仅注释引用。

## 3. 部署同步

1. `make build`，产物 `bin/resin`。
2. 备份：`/dData/resin/backups/bin-$(date +%Y%m%d-%H%M)/resin`，复制而非移动当前二进制。
3. 替换：`install -m 755 bin/resin /dData/resin/bin/resin`。
4. `sudo systemctl restart resin.service`，等待 active。
5. 验收：
   - `strings /dData/resin/bin/resin | grep 'build -tags=with_quic'`
   - 节点 API 查两个 Sydney hysteria2 节点的 `last_error`/`failure_count`
   - 带数据库凭据经 proxy 请求目标站点，确认 200
6. 回滚：从新建备份目录复制回 `/dData/resin/bin/resin` 并重启；`backups/bin-20261208-1020` 保留不动。

## 4. 提交与推送

只暂存：`Makefile`、`README.md`、`README.zh-CN.md`、`.github/workflows/release.yml`、`Dockerfile`。其余 18 个改动与未跟踪文件不 `git add`。

提交信息示例：`build: 固化 resin 构建 tags 到 Makefile，避免漏 QUIC 支持`，按用户全局规则附 `Co-Authored-By: Claude Code <noreply@anthropic.com>`。

推送前确认 `origin` 指向 `github.com/wxh6667/Resin`，推送 `master`，不做 force。

## 5. 上游合并评估（不动主工作树）

主工作树有未提交改动，任何 `merge`/`stash` 都可能触碰它们。采用独立 worktree：

```bash
git worktree add /tmp/resin-upstream-sync -b sync/upstream-20261209 master
cd /tmp/resin-upstream-sync
git merge upstream/master
```

- 未提交改动不在 worktree 内，天然不受影响。
- 冲突集中在「本地新增功能 vs 上游删除」时，`merge` 结果会删除 sync 页/ASN/verified 等本地功能，不可直接接受。
- 因此先 merge 得冲突清单，再给两条路线：
  - A：整体接受上游重构（本地 12 个提交的功能需重新移植）
  - B：只 cherry-pick 上游 2 个提交（`4f3c653`、`806e9f6`），保留本地功能
- 编译验证：复制主仓库 `webui/dist` 到 worktree（embed 需要），再 `go build -tags "$(make -s print-tags)"`。若冲突导致无法编译，记录阻塞文件。
- 结论写入 `.trellis/tasks/12-09-build-tags-sync/research/upstream-merge-report.md`，不推送、不合并进 master。
- 结束后 `git worktree remove /tmp/resin-upstream-sync`（分支保留供复查）。

## 6. 风险与回滚

| 风险 | 缓解 |
| --- | --- |
| 构建内存不足 | 部署前看 `MemAvailable`，低于 2 GiB 先停临时任务 |
| 新二进制异常 | 备份 + 复制回滚 + 重启 |
| 误提交本地未提交改动 | 只用 `git add <明确路径>`，提交前 `git status` 核对 |
| worktree 合并污染主树 | worktree 独立目录，操作不触碰主树 |
| 上游合并冲突过大 | 本任务只评估，不落 master |

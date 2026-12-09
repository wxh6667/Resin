# 实施计划：固化构建 tags 并同步部署与上游合并

## 顺序与验证

### Step 1 构建入口
- [ ] 新建 `Makefile`（内容见 design.md），默认 `BUILD_TAGS` 为四个必需 tags。
- [ ] 在 `.gitignore` 增加 `/bin/`，避免构建产物进入版本库。
- [ ] 验证：`make -s print-tags` 输出 `with_quic with_wireguard with_grpc with_utls`。
- [ ] 验证：`make -n build` 展开的命令含四个 tags 和 buildinfo ldflags。

### Step 2 文档与 CI 引用
- [ ] `README.md`、`README.zh-CN.md` 构建段改为 `make build`，保留手动命令与漏 tag 告警。
- [ ] `.github/workflows/release.yml`：`TAGS="$(make -s print-tags) with_embedded_tor with_naive_outbound"`，替换写死字符串。
- [ ] `Dockerfile`：在 tags 行加注释「与 Makefile BUILD_TAGS 保持一致」。
- [ ] 验证：`grep -rn "with_quic" --include='*' . | grep -v .git/` 结果中本地构建事实来源仅为 Makefile，其余为注释/文档/追加 tags。

### Step 3 本地构建
- [ ] 检查 `free -h` 的 available，确认 ≥ 2 GiB。
- [ ] `make build`（首次会 `npm ci`，耗时较长）。
- [ ] 验证：`./bin/resin --version` 或 strings 中可见 `build -tags=with_quic,with_wireguard,with_grpc,with_utls`。
- [ ] 若失败：定位到具体步骤（npm / go），不省略错误。

### Step 4 部署同步
- [ ] 新建备份目录 `/dData/resin/backups/bin-<ts>/`，复制当前 `bin/resin` 进去。
- [ ] `install -m 755 bin/resin /dData/resin/bin/resin`。
- [ ] `systemctl restart resin.service`，确认 active 且日志无启动错误。
- [ ] 验收见 PRD R4（节点 API 两个 Sydney 节点、代理实测 200、binary tags）。
- [ ] 失败回滚：从备份目录复制回并重启，报告回滚结果。

### Step 5 提交与推送
- [ ] `git add Makefile .gitignore README.md README.zh-CN.md .github/workflows/release.yml Dockerfile`，逐一确认路径。
- [ ] `git status` 核对：其余 18 个改动仍为未暂存/未跟踪。
- [ ] `git commit`（信息按项目风格，末尾附 attribution）。
- [ ] 确认 `git remote get-url origin` 为 `https://github.com/wxh6667/Resin`。
- [ ] `git push origin master`（普通推送，不 force）。
- [ ] 验证：`git log --oneline -1`、`git status`、`origin/master` 与本地一致。

### Step 6 上游合并评估
- [ ] `git worktree add /tmp/resin-upstream-sync -b sync/upstream-20261209 master`。
- [ ] 在 worktree 内 `git merge upstream/master`，记录冲突文件与类型（本地新增 vs 上游删除 / 双方修改）。
- [ ] 复制主仓库 `webui/dist` 到 worktree，尝试 `go build -tags "<make print-tags 输出>" -o /tmp/resin-upstream-sync/bin/resin ./cmd/resin`。
- [ ] 结论写入 `.trellis/tasks/12-09-build-tags-sync/research/upstream-merge-report.md`：冲突清单、可编译性、推荐路线（整体接受 / cherry-pick / 放弃）。
- [ ] `git worktree remove /tmp/resin-upstream-sync`，保留分支 `sync/upstream-20261209`。
- [ ] 验证：主工作树 `git status` 与 Step 5 完成后一致，无新增未跟踪/删除。

### Step 7 收尾
- [ ] 对照 PRD Acceptance Criteria 逐条核实。
- [ ] 更新本次可复用的构建约束到 `.trellis/spec`（若 spec 有对应位置）。
- [ ] 汇报：构建入口位置与用法、部署结果、推送结果、上游报告路径与建议。

## Review gates

1. Step 2 完成后：确认 `grep` 结果符合单一来源，再进入构建。
2. Step 3 完成后：确认二进制带 tags，再部署。
3. Step 5 提交前：人工核对暂存列表，防止带入未授权改动。
4. Step 6 只产出评估，不合并进 master；路线选择由用户决定。

## 回滚点

- 部署：备份目录 + 已知可用 `backups/bin-20261208-1020/resin`。
- 推送：普通提交，可用 revert（不 reset --hard）。
- worktree：独立目录，删除即回滚，不影响主树。

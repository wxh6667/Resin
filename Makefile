# Resin 构建入口。
#
# BUILD_TAGS 是本地/通用构建的唯一事实来源。漏掉 with_quic 会导致
# hysteria2 节点启动时报 "QUIC is not included in this build" 并被熔断，
# 因此不要把默认值改窄；CI 通过 `make -s print-tags` 读取后再追加其发行版
# 特有 tags。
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

.PHONY: all build webui print-tags clean

all: build

build: webui
	CGO_ENABLED=0 $(GO) build -trimpath -tags "$(BUILD_TAGS)" -ldflags "$(LDFLAGS)" -o $(OUT) ./cmd/resin

webui:
	@[ -d webui/node_modules ] || (cd webui && npm ci)
	cd webui && npm run build

print-tags:
	@echo $(BUILD_TAGS)

clean:
	rm -f $(OUT)

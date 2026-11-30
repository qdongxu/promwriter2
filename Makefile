# promwriter 构建脚本
# 产物名由 BINARY 变量控制（go build -o 覆盖默认的 module 名规则）

BINARY  ?= promwriter
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT)

# 目标平台：macos arm64, linux amd64/arm64
PLATFORMS := darwin/arm64 linux/amd64 linux/arm64

.DEFAULT_GOAL := build

.PHONY: build release test vet clean help

build: ## 构建本机平台产物 → bin/
	go build -trimpath -ldflags '$(LDFLAGS)' -o bin/$(BINARY) .

release: ## 交叉编译全平台产物 + SHA256 校验和 → dist/
	@mkdir -p dist
	@set -e; for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; \
		echo ">> building $(BINARY) $${os}/$${arch}"; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch \
			go build -trimpath -ldflags '$(LDFLAGS)' -o dist/$(BINARY)-$${os}-$${arch} .; \
	done
	@cd dist && shasum -a 256 $(BINARY)-* > SHA256SUMS
	@ls -lh dist/

test: ## 运行全部测试
	go test ./...

vet: ## go vet 静态检查
	go vet ./...

clean: ## 清理构建产物
	rm -rf bin dist

help: ## 显示帮助
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}'

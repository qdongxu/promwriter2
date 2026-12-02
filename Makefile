# promwriter 构建脚本
# 产物名由 BINARY 变量控制（go build -o 覆盖默认的 module 名规则）

BINARY  ?= promwriter
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT)

# 目标平台：macos arm64, linux amd64/arm64
PLATFORMS := darwin/arm64 linux/amd64 linux/arm64

# release 需联网校验远端一致性；origin 是自签 gitea，fetch/ls-remote 要关闭证书校验。
# 若日后 origin 换为正规 CA 远端：make release GIT_FETCH_SSL=
GIT_FETCH_SSL ?= -c http.sslVerify=false

.DEFAULT_GOAL := build

.PHONY: build release test vet clean help

build: ## 构建本机平台产物 → bin/
	go build -trimpath -ldflags '$(LDFLAGS)' -o bin/$(BINARY) .

release: ## 发布：检查(main/干净/与远端一致/HEAD有tag且已推origin) → 全平台编译打包 → dist/*.tar.gz
	@set -e; \
	branch=$$(git rev-parse --abbrev-ref HEAD); \
	if [ "$$branch" != "main" ]; then \
		echo "release: 当前分支 $$branch，只允许在 main 上发布"; \
		exit 1; \
	fi; \
	if [ -n "$$(git status --porcelain)" ]; then \
		echo "release: 工作区不干净（先提交或清理）"; \
		git status --short; \
		exit 1; \
	fi; \
	git $(GIT_FETCH_SSL) fetch origin main \
		|| { echo "release: fetch origin/main 失败"; exit 1; }; \
	if [ "$$(git rev-parse HEAD)" != "$$(git rev-parse origin/main)" ]; then \
		echo "release: 本地 main 与 origin/main 不一致（先 git push）"; \
		exit 1; \
	fi; \
	tag=$$(git describe --exact-match --tags HEAD 2>/dev/null || true); \
	if [ -z "$$tag" ]; then \
		echo "release: HEAD 上没有 tag（git tag v0.1.0 并 git push origin v0.1.0）"; \
		exit 1; \
	fi; \
	if [ -z "$$(git $(GIT_FETCH_SSL) ls-remote origin "refs/tags/$$tag")" ]; then \
		echo "release: tag $$tag 在本地存在但未推送至 origin（git push origin $$tag）"; \
		exit 1; \
	fi; \
	echo "release: main @ $$tag — 检查通过"; \
	rm -rf dist; \
	mkdir -p dist; \
	for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; name=$(BINARY)-$${os}-$${arch}-$$tag; \
		echo ">> building $$name"; \
		mkdir -p dist/$$name; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch \
			go build -trimpath \
			-ldflags "-s -w -X main.version=$$tag -X main.commit=$(COMMIT)" \
			-o dist/$$name/$(BINARY) .; \
		cp promwriter_example.yml dist/$$name/promwriter_example.yml; \
		tar -czf dist/$$name.tar.gz -C dist $$name; \
		rm -rf dist/$$name; \
	done; \
	( cd dist && shasum -a 256 *.tar.gz > SHA256SUMS ); \
	echo; \
	ls -lh dist/

test: ## 运行全部测试
	go test ./...

vet: ## go vet 静态检查
	go vet ./...

clean: ## 清理构建产物
	rm -rf bin dist

help: ## 显示帮助
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}'

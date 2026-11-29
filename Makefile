# Many Go tools take file globs or directories as arguments instead of packages.
PKG_FILES ?= *.go hashkit/*.go examples/*/*.go

# Docker Compose v2 ships as the `docker compose` plugin; fall back to the legacy binary.
COMPOSE ?= $(shell docker compose version >/dev/null 2>&1 && echo "docker compose" || echo docker-compose)
REDIS_DIR := scripts/redis

all: build

.PHONY: all build test unit-test coverage lint setup-redis teardown-redis nop

build: lint
	go build ./...

# Integration and unit tests; Redis masters with replicas are started with docker compose.
test: setup-redis
	@go test -race ./...; status=$$?; cd $(REDIS_DIR) && $(COMPOSE) down; exit $$status

# Tests that do not need Redis.
unit-test:
	go test -race -skip '^TestGinkgoSuite$$' ./...

coverage: setup-redis
	@go test -race -covermode=atomic -coverprofile=coverage.out ./...; status=$$?; cd $(REDIS_DIR) && $(COMPOSE) down; exit $$status

lint:
	@rm -rf lint.log
	@# Download modules first: on a cold module cache "go: downloading ..." would end up in lint.log.
	@go mod download
	@printf $(CCCOLOR)"Checking format...\n"$(ENDCOLOR)
	@gofmt -d -s $(PKG_FILES) 2>&1 | tee lint.log
	@printf $(CCCOLOR)"Checking vet...\n"$(ENDCOLOR)
	@go vet ./... 2>&1 | tee -a lint.log;
	@[ ! -s lint.log ]

setup-redis: nop
	cd $(REDIS_DIR) && $(COMPOSE) up -d
	COMPOSE="$(COMPOSE)" $(REDIS_DIR)/wait.sh || { cd $(REDIS_DIR) && $(COMPOSE) down; exit 1; }

teardown-redis: nop
	cd $(REDIS_DIR) && $(COMPOSE) down

nop:

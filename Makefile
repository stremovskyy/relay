SHELL := /bin/bash
export GOWORK := off

MODULES := $(patsubst %/go.mod,%,$(sort $(wildcard adapters/*/go.mod examples/*/go.mod integration/*/go.mod)))
CORE_TAGS := $(if $(filter 1,$(RELAY_SQLITE_TEST)),-tags=relay_sqlite_test)

.PHONY: test integration check check-core check-security examples quickstart quickstart-distributed check-distributed genesis check-genesis prism check-prism virtualcpu check-virtualcpu check-chaos external external-compile
test:
	go test ./...
integration:
	go test -race -tags relay_sqlite_test ./...
check: check-core external-compile
check-core:
	@set -e -o pipefail; \
		unformatted=$$(find . -path './.git' -prune -o -name '*.go' -print0 | xargs -0 gofmt -l); \
		if [[ -n "$$unformatted" ]]; then printf '%s\n' "$$unformatted"; exit 1; fi
	go vet ./...
	go test -race $(CORE_TAGS) ./...
	CGO_ENABLED=0 go test ./...
	@test "$$(GOPROXY=off CGO_ENABLED=0 go run ./examples/quickstart)" = 'Sum of squares of [5 12] = 169'
check-security:
	@set -eu; \
		sdk=$$(go env GOROOT); \
		export PATH="$$sdk/bin:$$PATH" GOTOOLCHAIN=local; \
		for module in . $(MODULES); do \
			printf 'Scanning %s\n' "$$module"; \
			(cd "$$module" && govulncheck -show version -test -tags relay_sqlite_test ./...); \
		done
examples quickstart:
	@go run ./examples/quickstart
quickstart-distributed:
	@./examples/distributed/run.sh
check-distributed:
	@./examples/distributed/run.sh --check
genesis prism:
	@bash examples/infra/host/demo.sh $@
check-genesis check-prism:
	@bash examples/infra/host/demo.sh $(@:check-%=%) --check
virtualcpu:
	@./examples/virtualcpu/run.sh
check-virtualcpu:
	@./examples/virtualcpu/run.sh --check
check-chaos:
	CHAOS=check $(MAKE) check-distributed
	CHAOS=check $(MAKE) check-genesis
	CHAOS=check $(MAKE) check-prism
	CHAOS=check $(MAKE) check-virtualcpu
external-compile:
	@set -eu; \
		for module in $(MODULES); do \
			go -C "$$module" mod verify; \
			go -C "$$module" vet -mod=readonly ./...; \
			go -C "$$module" test -mod=readonly -race -run '^$$' ./...; \
		done
external:
	@set -eu -o pipefail; \
		: "$${REDIS_ADDR:?Set REDIS_ADDR}" "$${KAFKA_BROKERS:?Set KAFKA_BROKERS}" \
		  "$${MYSQL_DSN:?Set MYSQL_DSN}" "$${POSTGRES_DSN:?Set POSTGRES_DSN}"; \
		log=$$(mktemp); trap 'rm -f "$$log"' EXIT; \
		for module in $(MODULES); do \
			printf 'Testing %s\n' "$$module"; \
			go -C "$$module" test -mod=readonly -race -count=1 -v ./... | tee "$$log"; \
			if grep -Eq '^[[:space:]]*--- SKIP:' "$$log"; then \
				printf 'Skipped integration test in %s\n' "$$module" >&2; exit 1; \
			fi; \
		done

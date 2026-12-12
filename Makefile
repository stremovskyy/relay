.PHONY: test integration check check-core check-security check-consumer examples quickstart quickstart-distributed check-distributed genesis check-genesis prism check-prism virtualcpu check-virtualcpu check-chaos external external-compile bootstrap-external release-check package
test:
	go test ./...
integration:
	go test -race -tags relay_sqlite_test ./...
check: check-core external-compile
check-core:
	./scripts/check.sh
check-security:
	./scripts/check-security.sh
check-consumer:
	python3 scripts/check-consumer.py
examples quickstart:
	@go run ./examples/quickstart
quickstart-distributed:
	@./scripts/quickstart-distributed.sh
check-distributed:
	@./scripts/quickstart-distributed.sh --check
genesis:
	@./scripts/genesis.sh
check-genesis:
	@./scripts/genesis.sh --check
prism:
	@./scripts/prism.sh
check-prism:
	@./scripts/prism.sh --check
virtualcpu:
	@./examples/virtualcpu/run.sh
check-virtualcpu:
	@./examples/virtualcpu/run.sh --check
check-chaos:
	CHAOS=check $(MAKE) check-distributed
	CHAOS=check $(MAKE) check-genesis
	CHAOS=check $(MAKE) check-prism
	CHAOS=check $(MAKE) check-virtualcpu
bootstrap-external:
	./scripts/bootstrap-external.sh
external-compile:
	./scripts/check-external.sh --compile
external:
	./scripts/check-external.sh --integration
release-check:
	./scripts/release-check.sh
package:
	python3 scripts/package.py --output ../relay-source-archives

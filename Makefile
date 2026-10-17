.PHONY: test integration check check-core check-security check-consumer examples quickstart external external-compile bootstrap-external release-check package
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

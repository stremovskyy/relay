.PHONY: test integration check check-core check-security check-consumer setup setup-env setup-existing examples examples-doctor quickstart demo-batch demo-webhook demo-workspace demo-payment generate external external-compile bootstrap-external release-check package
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
setup-env:
	@if [ "$$RELAY_ENV_FILE" != "-" ]; then python3 scripts/init-example-env.py --file "$${RELAY_ENV_FILE:-examples/.env}"; fi
setup:
	./scripts/setup-examples.sh
setup-existing:
	./scripts/setup-examples.sh --no-containers
examples:
	./scripts/smoke-examples.sh
examples-doctor:
	@case "$$RELAY_ENV_FILE" in ""|-|/*) ;; *) export RELAY_ENV_FILE="$$PWD/$$RELAY_ENV_FILE" ;; esac; \
		cd examples && GOWORK=off go run -mod=readonly ./quickstart -check
quickstart demo-batch demo-webhook demo-workspace demo-payment:
	@bash ./scripts/quickstart.sh $(@:demo-%=%)
generate:
	./scripts/generate.sh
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

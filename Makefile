.PHONY: test integration check check-core check-security check-consumer examples quickstart quickstart-distributed external external-compile bootstrap-external release-check package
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
	@set -e; cd examples/distributed; \
	export COMPOSE_PROJECT_NAME=relay-quickstart-$$$$; \
	trap 'docker compose --progress quiet down --volumes --rmi local' EXIT; \
	docker compose --progress quiet up --build --quiet-build --detach; \
	docker compose wait caller >/dev/null 2>&1 || { docker compose logs caller square sum; exit 1; }; \
	docker compose logs --no-color square; \
	docker compose logs --no-color sum; \
	docker compose logs --no-color caller; \
	docker compose exec -T mysql bash -s < ../../scripts/check-distributed.sh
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

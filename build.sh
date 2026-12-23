#!/bin/sh
set -eu
cd "$(dirname "$0")"
export GOWORK=off
cp -f "$(go env GOROOT)/lib/wasm/wasm_exec.js" .
cp -f "$(go env GOROOT)/LICENSE" GO-LICENSE.txt
cd demo
go mod verify
GOOS=js GOARCH=wasm CGO_ENABLED=0 go build -mod=readonly -trimpath -buildvcs=false -ldflags="-s -w" -o ../relay.wasm .
gzip -9n < ../relay.wasm > ../relay.wasm.gz

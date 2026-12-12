FROM golang:1.27.5-alpine@sha256:5f45016684b61f62471a0fb44e9f5db16a4583df2cd2897c8e601123415c124d AS build
WORKDIR /src
COPY go.mod ./
COPY adapters/asynq/go.mod adapters/asynq/
COPY examples/infra/go.mod examples/infra/
COPY examples/virtualcpu/go.mod examples/virtualcpu/go.sum examples/virtualcpu/
RUN go -C examples/virtualcpu mod download
COPY *.go ./
COPY internal internal
COPY security security
COPY store store
COPY adapters/asynq adapters/asynq
COPY examples/infra/chaos examples/infra/chaos
COPY examples/virtualcpu examples/virtualcpu
RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go -C examples/virtualcpu build -mod=readonly -trimpath -o /virtualcpu .

FROM alpine:3.24.4@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS assembler
RUN apk add --no-cache binutils-riscv-none-elf=2.45.1-r0
COPY --from=build /virtualcpu /virtualcpu
USER 65532:65532
ENTRYPOINT ["/virtualcpu", "assembler"]

FROM scratch
COPY --from=build /virtualcpu /virtualcpu
USER 65532:65532
ENTRYPOINT ["/virtualcpu"]

FROM golang:1.27.5-alpine@sha256:5f45016684b61f62471a0fb44e9f5db16a4583df2cd2897c8e601123415c124d AS build
WORKDIR /src
COPY go.mod ./
COPY adapters/asynq/go.mod adapters/asynq/
COPY examples/virtualcpu/go.mod examples/virtualcpu/go.sum examples/virtualcpu/
RUN go -C examples/virtualcpu mod download
COPY *.go ./
COPY internal internal
COPY security security
COPY store store
COPY adapters/asynq adapters/asynq
COPY examples/virtualcpu examples/virtualcpu
RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go -C examples/virtualcpu build -mod=readonly -trimpath -o /virtualcpu .

FROM scratch
COPY --from=build /virtualcpu /virtualcpu
USER 65532:65532
ENTRYPOINT ["/virtualcpu"]

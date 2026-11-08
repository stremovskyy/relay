FROM golang:1.27.5-alpine@sha256:5f45016684b61f62471a0fb44e9f5db16a4583df2cd2897c8e601123415c124d AS build
WORKDIR /src
COPY go.mod ./
COPY adapters/asynq/go.mod adapters/asynq/
COPY examples/distributed/go.mod examples/distributed/go.sum examples/distributed/
RUN go -C examples/distributed mod download
COPY . .
ARG PACKAGE
RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go -C examples/distributed build -mod=readonly -trimpath -o /app "./${PACKAGE}"

FROM scratch
COPY --from=build /app /app
USER 65532:65532
ENTRYPOINT ["/app"]

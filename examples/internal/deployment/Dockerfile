FROM golang:1.27.5@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS build
WORKDIR /src
COPY . .
WORKDIR /src/examples
# Dependencies must be resolved and go.sum reviewed before building.
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -o /relay-service ./internal/deployment

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /relay-service /relay-service
USER 65532:65532
ENTRYPOINT ["/relay-service"]

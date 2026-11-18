FROM golang:1.27.5-alpine@sha256:5f45016684b61f62471a0fb44e9f5db16a4583df2cd2897c8e601123415c124d AS build
WORKDIR /src
COPY go.mod ./

FROM mysql:8.4.13@sha256:8c233bad33d520a7aae1c1e619c3a9775f4a1ba2d463d692fada04ec7f40be00 AS mysql-base
COPY store/sqlstore/schema/mysql.sql /demo/schema.sql
COPY --chmod=0644 examples/distributed/init.sh /docker-entrypoint-initdb.d/init.sh

FROM mysql-base AS database
RUN install -d -m 700 -o mysql -g mysql /demo/caller /demo/square /demo/sum

FROM mysql-base AS genesis-db
RUN install -d -m 700 -o mysql -g mysql /demo/caller /demo/gravity
COPY examples/distributed/genesis/schema.sql /docker-entrypoint-initdb.d/world.sql

FROM build AS program
COPY adapters/asynq/go.mod adapters/asynq/
COPY examples/distributed/go.mod examples/distributed/go.sum examples/distributed/
RUN go -C examples/distributed mod download
COPY . .
ARG PACKAGE
RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go -C examples/distributed build -mod=readonly -trimpath -o /app "./${PACKAGE}"

FROM scratch
COPY --from=program /app /app
USER 999:999
ENTRYPOINT ["/app"]

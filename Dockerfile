FROM golang:1.26 AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOAMD64=v1 go build -trimpath -o /node ./cmd/node

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* && useradd --create-home --uid 10001 node
COPY --from=builder /node /usr/local/bin/ai-builder-node
USER node
WORKDIR /home/node
ENTRYPOINT ["/usr/local/bin/ai-builder-node"]
# Mount config/private state/workspaces; install desired Harnesses in an owner-built image.

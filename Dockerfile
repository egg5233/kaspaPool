# Build stage
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /kaspool .

# Runtime stage
FROM alpine:3.20
RUN adduser -D -u 10001 kaspool
USER kaspool
# Working directory holds runtime artifacts such as the found-block outbox
# (failed-block-records.jsonl); mount it if you want them to survive the
# container.
WORKDIR /data
COPY --from=build /kaspool /usr/local/bin/kaspool

# Mount your config at /etc/kaspool/config.json (or override the argument).
ENTRYPOINT ["kaspool"]
CMD ["/etc/kaspool/config.json"]

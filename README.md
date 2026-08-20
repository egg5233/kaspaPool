# kaspool

A high-performance [Kaspa](https://kaspa.org) stratum mining pool written in Go.

This is a standalone stratum server, not a full pool portal: it talks to
`kaspad` nodes, hands out work to miners, validates shares, submits found
blocks, and records everything in Redis. Payouts and the web frontend are
separate concerns built on top of the Redis data.

It ran as a production pool for years, serving both GPU miners and
ASICs (IceRiver, AntMiner-family, GoldShell, iBeLink) — each of which
speaks its own slightly different stratum dialect.

## Architecture

```
                  ┌────────────────────────────────────────────┐
                  │                   pool                     │
                  │  wires everything together at startup      │
                  └────┬──────────┬───────────┬───────────┬────┘
                       │          │           │           │
                 ┌─────▼────┐ ┌───▼────┐ ┌────▼─────┐ ┌───▼────┐
   miners ──────►│ stratum  │ │  jobs  │ │ daemons  │ │  api   │◄── operator
  (TCP/TLS)      │  server  │ │manager │ │ (kaspad  │ │ (HTTP) │
                 └─────┬────┘ └───▲────┘ │  gRPC)   │ └────────┘
                       │          │      └────▲─────┘
                 ┌─────▼────┐ ┌───┴────┐      │
                 │ client   │ │storage │   kaspad nodes
                 │ per conn │ │(Redis) │   (with failover)
                 └──────────┘ └────────┘
```

- **stratum** — the heart of the pool. One `Client` per connection, with a
  read loop, a serialized write loop, and broker-based job broadcast. A
  `SplitListener` sniffs the first byte of each connection so plain TCP,
  TLS, and HAProxy PROXY-protocol traffic can share a port. Per-miner
  quirk detection adapts the protocol to each ASIC firmware's dialect.
- **jobs** — turns `kaspad` block templates into mining jobs. Keeps the
  last 8 jobs so shares against a slightly stale job can still be
  validated (some ASIC firmware submits against replaced jobs).
- **daemons** — gRPC clients for multiple redundant `kaspad` nodes, with
  reconnect handling and new-block-template notifications. Block
  submission fails over to any synced node.
- **vardiff** — per-connection variable difficulty: tracks the time
  between shares in a ring buffer and retargets toward a configured
  share rate, with ASIC-specific pinning.
- **bans** — bans IPs that flood the socket, fail authorization, or
  submit too many invalid shares; supports an operator whitelist in Redis.
- **storage** — share accounting in Redis: per-round PPLNS shares,
  hashrate samples, found blocks, and pool statistics. Shares are queued
  through a bounded writer pool with retries and idempotent members; a
  share is only acknowledged to the miner after it has been admitted for
  accounting, and if the queue saturates the miner receives an explicit
  rejection (stratum error 20) instead of a silent credit loss.
  Found-block records retry with backoff and fall back to a local outbox
  file (`failed-block-records.jsonl`) so a Redis outage can never lose a
  block silently.
- **api** — a small HTTP API for operations: unban an IP, reset miner
  connections, health checks.
- **config / types / utils** — configuration structs, the `Share` type,
  and a few small helpers.

## Running

Requirements: Go 1.25+, Redis, and at least one synced `kaspad` node with
the gRPC interface enabled.

```sh
go build
cp config.example.json config.json   # edit addresses, ports, Redis
./kaspool config.json                # or: APP_CONF=config.json ./kaspool
```

Every option lives in [`config.example.json`](config.example.json):
stratum ports (with optional TLS and per-port difficulty), the vardiff
band, banning thresholds, the kaspad daemons, and Redis. The config is
validated at startup, so a missing or nonsensical value fails fast with a
clear error instead of surfacing later at runtime.

Security-relevant options:

- `ports.<n>.proxyProtocol` — off by default. Only enable it on ports
  reachable exclusively through a trusted load balancer; on an exposed
  port any client could spoof its source address with a PROXY header.
- `storage.tls.insecureSkipVerify` — off by default; leave it off unless
  you are testing against a Redis instance with a self-signed cert.
- The HTTP API serves only its own routes (no pprof); mutating endpoints
  (`/unban`, `/reset*`) answer loopback callers only. Still, bind it to a
  private address. The pprof endpoint listens separately on
  `localhost:6061`.

### Docker

```sh
docker build -t kaspool .
docker run -v $PWD/config.json:/etc/kaspool/config.json \
           -v kaspool-data:/data kaspool
```

The `/data` volume holds runtime artifacts such as the found-block outbox.

## Health & monitoring

- `GET /hb` — load-balancer health check. Returns 200 only when a
  connected, synced daemon exists **and** accounting is trustworthy
  (Redis reachable, share queue below 90% capacity). A pool that would
  accept shares it cannot credit reports 503.
- `GET /health` — JSON detail for operators: per-daemon connect/sync
  state plus storage counters (queue depth, dropped shares, failed share
  writes, failed block writes).

## Tests

```sh
go test -race ./...
```

The pure logic (vardiff retargeting, worker-name parsing, nonce/job-id
handling, address validation) is covered by table-driven tests. The
storage pipeline (queue admission, drain-on-shutdown, retry idempotency,
block outbox, health) is tested against an in-process Redis
([miniredis](https://github.com/alicebob/miniredis)), and the PROXY
protocol path has malformed-header and slow-client timeout tests. CI runs
build, vet, gofmt, the race suite, and `govulncheck` on every push.

## License

[MIT](LICENSE)

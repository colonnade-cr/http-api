# queryflow-http-api

HTTP, Server-Sent Events (SSE), and WebSocket SQL query and streaming API server for QueryFlow—providing a production REST/streaming HTTP gateway (analogous to ClickHouse HTTP / DuckDB/DataFusion HTTP API servers) with JSON, NDJSON, CSV, and Apache Arrow IPC Stream response formats plus live `EMIT CHANGES` delta streaming and PromQL/Grafana endpoints.

## Features

- **Multi-format SQL query endpoint (`POST /v1/sql`):** Negotiates JSON, NDJSON, CSV, and Apache Arrow IPC Stream responses (`arrow-ipc`) with bounded body/decompression limits and configurable query timeouts.
- **Live streaming via SSE & WebSocket:** Streams continuous queries and `EMIT CHANGES` changelog deltas (`+I`/`-U`/`+U`/`-D`) over Server-Sent Events (`GET /v1/stream`, with cursor resume and automatic keepalives) and WebSockets (`GET /v1/ws`) with clean cancellation on disconnect.
- **Security & multi-tenancy:** Built-in Bearer token or pluggable `QueryFlow::Security::AuthProvider`, `QuotaEnforcer`, `UsageMeter`, and optional TLS (`OpenSSL::SSL::Context::Server`).
- **Built-in observability & PromQL:** Integrates with `QueryFlow::Metrics::QueryRegistry` and `queryflow-otel` to expose `/health`, `/v1/tables`, `/metrics` (Prometheus exposition), `/api/v1/{query,query_range,labels,series}`, and `/api/v1/write` (Prometheus Remote-Write).

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  queryflow-http-api:
    github: queryflow-cr/http-api
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, `libssl-dev`, and the Rust toolchain (`cargo` / `rustc`) via `queryflow-engine`, `queryflow-connectors`, `queryflow-otel`, and `queryflow-metrics`.

## Quick Example

```crystal
require "queryflow-http-api"

session = QueryFlow::Session.new
server = QueryFlow::HttpApi::Server.new(
  session,
  host: "127.0.0.1",
  port: 8080,
  auth_token: ENV["QUERYFLOW_API_TOKEN"]?,
)

bound_port = server.start
puts "QueryFlow HTTP/SSE/WS API listening on http://127.0.0.1:#{bound_port}"
server.stop
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT — see [LICENSE](LICENSE).

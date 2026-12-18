# querious-http-api

HTTP, Server-Sent Events (SSE), and WebSocket SQL query and streaming API server for Querious—providing a production REST/streaming HTTP gateway (analogous to ClickHouse HTTP / DuckDB/DataFusion HTTP API servers) with JSON, NDJSON, CSV, and Apache Arrow IPC Stream response formats plus live `EMIT CHANGES` delta streaming.

## Features

- **Multi-format SQL query endpoint (`POST /v1/sql`):** Negotiates JSON, NDJSON, CSV, and Apache Arrow IPC Stream responses (`querious-arrow-ipc`) with bounded body/decompression limits and configurable query timeouts.
- **Live streaming via SSE & WebSocket:** Streams continuous queries and `EMIT CHANGES` changelog deltas (`+I`/`-U`/`+U`/`-D`) over Server-Sent Events (with automatic keepalives) and WebSockets with clean cancellation on disconnect.
- **Security & multi-tenancy:** Built-in Bearer token or pluggable `Querious::Security::AuthProvider`, `QuotaEnforcer`, `UsageMeter`, and optional TLS (`OpenSSL::SSL::Context::Server`).
- **Built-in observability:** Integrates with `Querious::Metrics::QueryRegistry` and `querious-otel` (`PrometheusExporter`) to expose `/metrics` and health/readiness endpoints.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-http-api:
    github: querious-cr/http-api
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, and `libssl-dev` (via `querious-connectors`, `querious-otel`, and `querious-metrics`).

## Quick Example

```crystal
require "querious-http-api"

session = Querious::Session.new
server = Querious::HttpApi::Server.new(
  session,
  host: "127.0.0.1",
  port: 8080,
  auth_token: ENV["QUERIOUS_API_TOKEN"]?,
)

bound_port = server.start
puts "Querious HTTP/SSE/WS API listening on http://127.0.0.1:#{bound_port}"
server.stop
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

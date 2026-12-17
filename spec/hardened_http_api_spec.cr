require "file_utils"
require "./spec_helper"

private def with_temp_tls_cert(&)
  dir = File.tempname("querious-tls")
  Dir.mkdir_p(dir)
  cert_path = File.join(dir, "cert.pem")
  key_path = File.join(dir, "key.pem")
  status = Process.run(
    "openssl",
    ["req", "-x509", "-newkey", "rsa:2048", "-nodes",
     "-keyout", key_path, "-out", cert_path,
     "-days", "1", "-subj", "/CN=127.0.0.1"],
    output: Process::Redirect::Close,
    error: Process::Redirect::Close,
  )
  raise "openssl failed to generate test cert" unless status.success?

  server_ctx = OpenSSL::SSL::Context::Server.new
  server_ctx.certificate_chain = cert_path
  server_ctx.private_key = key_path

  client_ctx = OpenSSL::SSL::Context::Client.new
  client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE

  begin
    yield server_ctx, client_ctx
  ensure
    FileUtils.rm_rf(dir)
  end
end

describe "Hardened Querious::HttpApi::Server" do
  it "enforces AuthProvider RBAC, QuotaEnforcer 429+Retry-After, max_body_bytes 413, UsageMeter, and Prometheus/Grafana API + Remote-Write" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      store = Querious::Otel::SeriesStore.new
      hub = Querious::Otel::OtelIngestHub.new(pool: pool, series_store: store)

      auth = Querious::Security::AuthProvider.new
      auth.add_api_key("ingest-tok", "acme", [Querious::Security::Role::Ingest])
      auth.add_api_key("query-tok", "acme", [Querious::Security::Role::Query])
      auth.add_api_key("admin-tok", "acme", [Querious::Security::Role::Admin])

      quota = Querious::Security::QuotaEnforcer.new(
        Querious::Security::QuotaConfig.new(max_concurrent_queries: 2)
      )
      meter = Querious::Security::UsageMeter.new

      base_ms = 1_700_000_000_000_i64
      series = [
        Querious::Otel::RemoteWriteCodec::PromTimeSeries.new(
          labels: {"__name__" => "req_total", "service" => "web"},
          samples: [
            Querious::Otel::RemoteWriteCodec::PromSample.new(10.0, base_ms),
            Querious::Otel::RemoteWriteCodec::PromSample.new(70.0, base_ms + 60_000_i64),
          ],
        ),
      ]
      rw_payload = Querious::Otel::RemoteWriteCodec.encode(series)
      points = Querious::Otel::RemoteWriteCodec.decode(rw_payload, tenant_id: "acme")
      points.each { |pt| store.record(pt) }
      metrics_batch = Querious::Otel::OtelBatchEncoder.encode_metrics(points, pool)
      session.register_batches("otel_metrics", Querious::Otel::METRICS_SCHEMA, [metrics_batch])

      server = Querious::HttpApi::Server.new(
        session: session,
        host: "127.0.0.1",
        port: 0,
        auth_provider: auth,
        quota_enforcer: quota,
        usage_meter: meter,
        max_body_bytes: 2048_i64,
        otel_hub: hub,
        series_store: store,
      )
      server.start

      begin
        # 1. Missing auth -> 401
        HTTP::Client.post("#{server.base_url}/v1/sql", body: "SELECT 1").status_code.should eq(401)

        # 2. Wrong role (Ingest key calling /v1/sql) -> 403
        HTTP::Client.post(
          "#{server.base_url}/v1/sql",
          headers: HTTP::Headers{"Authorization" => "Bearer ingest-tok"},
          body: "SELECT COUNT(*) FROM otel_metrics",
        ).status_code.should eq(403)

        # 3. Payload exceeding max_body_bytes -> 413
        HTTP::Client.post(
          "#{server.base_url}/v1/sql",
          headers: HTTP::Headers{"Authorization" => "Bearer query-tok"},
          body: "A" * 3000,
        ).status_code.should eq(413)

        # 4. POST /api/v1/write with Ingest role -> 204 No Content
        rw_res = HTTP::Client.post(
          "#{server.base_url}/api/v1/write",
          headers: HTTP::Headers{
            "Authorization"    => "Bearer ingest-tok",
            "Content-Encoding" => "snappy",
          },
          body: rw_payload,
        )
        rw_res.status_code.should eq(204)
        hub.metrics_ingested.should eq(2_i64)

        # 5. GET /api/v1/query (PromQL rate) -> 200 Grafana-compatible vector JSON
        eval_t = (base_ms + 60_000_i64).to_f64 / 1000.0
        q_res = HTTP::Client.get(
          "#{server.base_url}/api/v1/query?query=#{URI.encode_www_form("rate(req_total[2m])")}&time=#{eval_t}",
          headers: HTTP::Headers{"Authorization" => "Bearer query-tok"},
        )
        q_res.status_code.should eq(200)
        q_json = JSON.parse(q_res.body)
        q_json["status"].as_s.should eq("success")
        q_json["data"]["resultType"].as_s.should eq("vector")
        q_json["data"]["result"][0]["value"][1].as_s.to_f64.should be_close(1.0, 1e-6)

        # 6. GET /api/v1/query_range -> 200 matrix JSON
        r_res = HTTP::Client.get(
          "#{server.base_url}/api/v1/query_range?query=req_total&start=#{eval_t - 60.0}&end=#{eval_t}&step=60s",
          headers: HTTP::Headers{"Authorization" => "Bearer query-tok"},
        )
        r_res.status_code.should eq(200)
        r_json = JSON.parse(r_res.body)
        r_json["data"]["resultType"].as_s.should eq("matrix")
        r_json["data"]["result"][0]["values"].as_a.size.should eq(2)

        # 7. GET /api/v1/labels & /api/v1/label/service/values & /api/v1/series
        lbls = JSON.parse(HTTP::Client.get("#{server.base_url}/api/v1/labels", headers: HTTP::Headers{"Authorization" => "Bearer query-tok"}).body)
        lbls["data"].as_a.map(&.as_s).should contain("service")

        vals = JSON.parse(HTTP::Client.get("#{server.base_url}/api/v1/label/service/values", headers: HTTP::Headers{"Authorization" => "Bearer query-tok"}).body)
        vals["data"].as_a.map(&.as_s).should eq(["web"])

        ser = JSON.parse(HTTP::Client.get("#{server.base_url}/api/v1/series?match[]=req_total", headers: HTTP::Headers{"Authorization" => "Bearer query-tok"}).body)
        ser["data"].as_a.size.should eq(1)

        # 8. Quota concurrency limit -> 429 + Retry-After
        p1 = quota.acquire_query_slot!("acme")
        p2 = quota.acquire_query_slot!("acme")
        begin
          throttled = HTTP::Client.post(
            "#{server.base_url}/v1/sql",
            headers: HTTP::Headers{"Authorization" => "Bearer query-tok"},
            body: "SELECT COUNT(*) FROM otel_metrics",
          )
          throttled.status_code.should eq(429)
          throttled.headers["Retry-After"].to_i.should be >= 1
        ensure
          p1.release
          p2.release
        end

        # 9. UsageMeter recorded both ingest and queries, and /metrics includes tenant usage
        snap = meter.snapshot("acme")
        snap.ingested_datapoints.should eq(2_i64)
        snap.query_count.should be >= 5_i64
        prom_metrics = HTTP::Client.get("#{server.base_url}/metrics", headers: HTTP::Headers{"Authorization" => "Bearer query-tok"}).body
        prom_metrics.should contain(%(querious_tenant_queries_total{tenant="acme"}))
      ensure
        server.stop
        hub.close
        metrics_batch.release
      end
    end
  end

  it "supports SSE Last-Event-ID cursor resume and periodic : keepalive comments" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("n", Querious::Columnar::DataType.int64, nullable: false),
      ])
      batch = Querious::Columnar::RecordBatch.new(
        schema,
        [Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool)] of Querious::Columnar::ColumnArray
      )
      tbl = session.register_batches("nums", schema, [batch])

      server = Querious::HttpApi::Server.new(
        session: session,
        host: "127.0.0.1",
        port: 0,
        sse_keepalive_interval: 25.milliseconds,
      )
      server.start

      begin
        # Resume from Last-Event-ID: 1 -> should skip event id 1 (n=10) and deliver ids 2 & 3 (n=20, n=30)
        res = HTTP::Client.get(
          "#{server.base_url}/v1/stream?sql=#{URI.encode_www_form("SELECT n FROM nums ORDER BY n")}",
          headers: HTTP::Headers{"Last-Event-ID" => "1"},
        )
        res.status_code.should eq(200)
        ids = [] of Int64
        vals = [] of Int64
        res.body.each_line do |line|
          if line.starts_with?("id:")
            ids << line[3..].strip.to_i64
          elsif line.starts_with?("data:")
            parsed = JSON.parse(line[5..].strip)
            if row = parsed["row"]?
              vals << row["n"].as_i64
            end
          end
        end
        ids.should eq([2_i64, 3_i64])
        vals.should eq([20_i64, 30_i64])

        # Verify `: keepalive` comment arrives on an idle unbounded stream
        ch = Channel(Querious::StreamMessage).new(2)
        session.register_stream("idle_nums", schema, ch)
        saw_keepalive = false
        spawn do
          sleep 75.milliseconds
          ch.send(Querious::EndOfStream.new)
        end
        res2 = HTTP::Client.get("#{server.base_url}/v1/stream?sql=#{URI.encode_www_form("SELECT n FROM idle_nums")}")
        saw_keepalive = res2.body.includes?(": keepalive")
        saw_keepalive.should be_true
        ch.close
      ensure
        server.stop
        tbl.release
      end
    end
  end

  it "serves HTTPS over TLS when ssl_context is configured" do
    with_temp_tls_cert do |server_ctx, client_ctx|
      with_checked_pool do |pool|
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        server = Querious::HttpApi::Server.new(
          session: session,
          host: "127.0.0.1",
          port: 0,
          ssl_context: server_ctx,
        )
        server.start
        server.base_url.should start_with("https://")

        begin
          client = HTTP::Client.new("127.0.0.1", server.port, tls: client_ctx)
          begin
            resp = client.get("/health")
            resp.status_code.should eq(200)
            JSON.parse(resp.body)["status"].as_s.should eq("ok")
          ensure
            client.close
          end
        ensure
          server.stop
        end
      end
    end
  end

  it "isolates multi-tenant PromQL queries via authenticated tenant_id and enforces per-query TaskContext memory & scan-byte budgets" do
    with_checked_pool do |pool|
      runtime = Querious::RuntimeEnv.default_parallel(memory_pool: pool)
      session = Querious::Session.new(runtime)
      store = Querious::Otel::SeriesStore.new

      auth = Querious::Security::AuthProvider.new
      auth.add_api_key("acme-tok", "acme", [Querious::Security::Role::Query])
      auth.add_api_key("beta-tok", "beta", [Querious::Security::Role::Query])

      # Populate multi-tenant metrics table with tenant_id column
      base_ns = 1_700_000_000_000_000_000_i64
      metrics_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("time_unix_nano", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("service_name", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("metric_type", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("value", Querious::Columnar::DataType.float64, nullable: false),
        Querious::Columnar::Field.new("unit", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("attributes_json", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("tenant_id", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      pt_acme = Querious::Otel::OtelMetricPoint.new(
        time_unix_nano: base_ns,
        service_name: "acme-api",
        name: "req_count",
        metric_type: "gauge",
        value: 11.0,
        attributes_json: %({"env":"acme-prod"}),
        tenant_id: "acme",
      )
      pt_beta = Querious::Otel::OtelMetricPoint.new(
        time_unix_nano: base_ns,
        service_name: "beta-api",
        name: "req_count",
        metric_type: "gauge",
        value: 99.0,
        attributes_json: %({"env":"beta-prod"}),
        tenant_id: "beta",
      )
      store.record(pt_acme)
      store.record(pt_beta)

      m_batch = Querious::Columnar::RecordBatch.new(
        metrics_schema,
        [
          Querious::Columnar::Int64Array.from_values([base_ns, base_ns], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["acme-api", "beta-api"], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["req_count", "req_count"], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["gauge", "gauge"], pool: pool),
          Querious::Columnar::Float64Array.from_values([11.0, 99.0], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["1", "1"], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values([%({"env":"acme-prod"}), %({"env":"beta-prod"})], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["acme", "beta"], pool: pool),
        ] of Querious::Columnar::ColumnArray
      )
      m_tbl = session.register_batches("otel_metrics", metrics_schema, [m_batch])

      # Allocate a large unrelated table in the GLOBAL memory pool (> 64KB)
      big_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("payload", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])
      big_ids = Array(Int64).new(4_000) { |i| i.to_i64 }
      big_strs = Array(String).new(4_000) { |i| "row-#{i}-" + ("x" * 24) }
      big_batch = Querious::Columnar::RecordBatch.new(
        big_schema,
        [
          Querious::Columnar::Int64Array.from_values(big_ids, pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(big_strs, pool: pool),
        ] of Querious::Columnar::ColumnArray
      )
      big_tbl = session.register_batches("big_table", big_schema, [big_batch])

      # Global pool now uses > 64KB; set acme's per-query memory limit to 32KB (32_768 bytes)
      # and scan limit to 10_000 bytes!
      pool.used_bytes.should be > 65_536_i64
      quota = Querious::Security::QuotaEnforcer.new(
        Querious::Security::QuotaConfig.new(
          max_query_memory_bytes: 32_768_i64,
          max_query_scan_bytes: 10_000_i64,
        )
      )

      server = Querious::HttpApi::Server.new(
        session: session,
        host: "127.0.0.1",
        port: 0,
        auth_provider: auth,
        quota_enforcer: quota,
        series_store: store,
      )
      server.start

      begin
        eval_t = base_ns.to_f64 / 1_000_000_000.0

        # 1. PromQL instant & range queries are strictly isolated per authenticated tenant
        acme_q = JSON.parse(HTTP::Client.get(
          "#{server.base_url}/api/v1/query?query=req_count&time=#{eval_t}",
          headers: HTTP::Headers{"Authorization" => "Bearer acme-tok"},
        ).body)
        acme_q["data"]["result"].as_a.size.should eq(1)
        acme_q["data"]["result"][0]["value"][1].as_s.to_f64.should be_close(11.0, 1e-6)

        beta_q = JSON.parse(HTTP::Client.get(
          "#{server.base_url}/api/v1/query?query=req_count&time=#{eval_t}",
          headers: HTTP::Headers{"Authorization" => "Bearer beta-tok"},
        ).body)
        beta_q["data"]["result"].as_a.size.should eq(1)
        beta_q["data"]["result"][0]["value"][1].as_s.to_f64.should be_close(99.0, 1e-6)

        acme_vals = JSON.parse(HTTP::Client.get(
          "#{server.base_url}/api/v1/label/env/values",
          headers: HTTP::Headers{"Authorization" => "Bearer acme-tok"},
        ).body)
        acme_vals["data"].as_a.map(&.as_s).should eq(["acme-prod"])

        # 2. Small query succeeds even though global pool.used_bytes > max_query_memory_bytes!
        small_res = HTTP::Client.post(
          "#{server.base_url}/v1/sql",
          headers: HTTP::Headers{"Authorization" => "Bearer acme-tok"},
          body: "SELECT name, value FROM otel_metrics WHERE tenant_id = 'acme'",
        )
        small_res.status_code.should eq(200)
        JSON.parse(small_res.body)["row_count"].as_i64.should eq(1_i64)

        # 3. Large scan exceeding max_query_scan_bytes (10_000 bytes) returns 429 Too Many Requests
        big_res = HTTP::Client.post(
          "#{server.base_url}/v1/sql",
          headers: HTTP::Headers{"Authorization" => "Bearer acme-tok"},
          body: "SELECT id, payload FROM big_table",
        )
        big_res.status_code.should eq(429)
        big_res.headers["Retry-After"].to_i.should be >= 1
      ensure
        server.stop
        m_tbl.release
        big_tbl.release
      end
    end
  end
end

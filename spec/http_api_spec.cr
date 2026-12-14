require "./spec_helper"

private def make_products_table(
  pool : Querious::Columnar::MemoryPool,
) : {Querious::Columnar::Schema, Querious::MemoryTable}
  schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: false),
  ])

  batch = Querious::Columnar::RecordBatch.new(
    schema,
    [
      Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
      Querious::Columnar::Utf8ViewArray.from_values(["Widget", "Gadget", "Gizmo"], pool: pool),
      Querious::Columnar::Float64Array.from_nullable([19.5, 42.0, nil], pool: pool),
      Querious::Columnar::BooleanArray.from_values([true, false, true], pool: pool),
    ] of Querious::Columnar::ColumnArray
  )

  {schema, Querious::MemoryTable.new(schema, [batch])}
end

private def make_changelog_batch(
  schema : Querious::Columnar::Schema,
  pool : Querious::Columnar::MemoryPool,
  regions : Array(String),
  amounts : Array(Float64),
  ops : Array(Querious::ChangelogOp)? = nil,
) : Querious::Columnar::RecordBatch
  ops_arr = ops ? Querious::Columnar::Int8Array.from_values(ops.map(&.value), pool: pool) : nil
  Querious::Columnar::RecordBatch.new(
    schema,
    [
      Querious::Columnar::Utf8ViewArray.from_values(regions, pool: pool),
      Querious::Columnar::Float64Array.from_values(amounts, pool: pool),
    ] of Querious::Columnar::ColumnArray,
    nil,
    nil,
    ops_arr
  )
end

private def with_server(
  session : Querious::Session,
  registry : Querious::Metrics::QueryRegistry = Querious::Metrics::QueryRegistry.new,
  auth_token : String? = nil,
  &
)
  server = Querious::HttpApi::Server.new(
    session: session,
    host: "127.0.0.1",
    port: 0,
    registry: registry,
    auth_token: auth_token,
  )
  server.start
  begin
    yield server
  ensure
    server.stop
  end
end

describe Querious::HttpApi::Server do
  orders_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
  ])

  it "serves GET /health, GET /v1/tables, and enforces optional Bearer token auth" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      _, products_table = make_products_table(pool)
      session.register_table("products", products_table)

      ch = Channel(Querious::StreamMessage).new(4)
      session.register_stream("orders", orders_schema, ch)

      begin
        with_server(session, auth_token: "secret-token-123") do |server|
          server.port.should be > 0
          server.base_url.should eq("http://127.0.0.1:#{server.port}")

          # /health is accessible without auth
          health = HTTP::Client.get("#{server.base_url}/health")
          health.status_code.should eq(200)
          health.content_type.should eq("application/json")
          health_json = JSON.parse(health.body)
          health_json["status"].as_s.should eq("ok")
          health_json["version"].as_s.should eq("0.1.0")

          # Missing token -> 401
          unauth = HTTP::Client.get("#{server.base_url}/v1/tables")
          unauth.status_code.should eq(401)
          unauth.headers["WWW-Authenticate"]?.should eq("Bearer")
          JSON.parse(unauth.body)["error"].as_s.should eq("Unauthorized")

          # Wrong token -> 401
          wrong = HTTP::Client.get(
            "#{server.base_url}/v1/tables",
            headers: HTTP::Headers{"Authorization" => "Bearer wrong-token"}
          )
          wrong.status_code.should eq(401)

          # Valid Bearer token -> 200 with full table + column schemas
          ok = HTTP::Client.get(
            "#{server.base_url}/v1/tables",
            headers: HTTP::Headers{"Authorization" => "Bearer secret-token-123"}
          )
          ok.status_code.should eq(200)
          ok.content_type.should eq("application/json")
          tables = JSON.parse(ok.body)["tables"].as_a
          tables.size.should eq(2)

          orders_meta = tables.find! { |t| t["name"].as_s == "orders" }
          orders_meta["catalog"].as_s.should eq("querious")
          orders_meta["schema"].as_s.should eq("public")
          orders_meta["boundedness"].as_s.should eq("Unbounded")
          orders_meta["columns"].as_a.map { |c| c["name"].as_s }.should eq(["region", "amount"])

          products_meta = tables.find! { |t| t["name"].as_s == "products" }
          products_meta["boundedness"].as_s.should eq("Bounded")
          products_meta["columns"].as_a.map { |c| c["name"].as_s }.should eq(["id", "name", "price", "active"])
          products_meta["columns"].as_a[2]["nullable"].as_bool.should be_true
        end
      ensure
        ch.close
        products_table.release
      end
    end
  end

  it "executes POST /v1/sql in JSON, NDJSON, CSV, and Apache Arrow IPC Stream formats" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      _, products_table = make_products_table(pool)
      session.register_table("products", products_table)
      registry = Querious::Metrics::QueryRegistry.new

      begin
        with_server(session, registry: registry) do |server|
          sql = "SELECT id, name, price, active FROM products ORDER BY id"

          # 1. JSON via JSON body
          json_res = HTTP::Client.post(
            "#{server.base_url}/v1/sql",
            headers: HTTP::Headers{"Content-Type" => "application/json"},
            body: {"sql" => sql, "format" => "json"}.to_json
          )
          json_res.status_code.should eq(200)
          json_res.content_type.should eq("application/json")
          parsed = JSON.parse(json_res.body)
          parsed["row_count"].as_i64.should eq(3_i64)
          parsed["schema"].as_a.map { |f| f["name"].as_s }.should eq(["id", "name", "price", "active"])
          rows = parsed["rows"].as_a
          rows.size.should eq(3)
          rows[0]["id"].as_i64.should eq(1_i64)
          rows[0]["name"].as_s.should eq("Widget")
          rows[0]["price"].as_f.should eq(19.5)
          rows[0]["active"].as_bool.should be_true
          rows[2]["price"].raw.should be_nil

          # 2. NDJSON via raw SQL body + Accept header
          ndjson_res = HTTP::Client.post(
            "#{server.base_url}/v1/sql",
            headers: HTTP::Headers{
              "Content-Type" => "text/plain",
              "Accept"       => "application/x-ndjson",
            },
            body: sql
          )
          ndjson_res.status_code.should eq(200)
          ndjson_res.content_type.should eq("application/x-ndjson")
          lines = ndjson_res.body.lines.reject(&.empty?)
          lines.size.should eq(3)
          JSON.parse(lines[0])["name"].as_s.should eq("Widget")
          JSON.parse(lines[1])["price"].as_f.should eq(42.0)
          JSON.parse(lines[2])["price"].raw.should be_nil

          # 3. CSV via ?format=csv query parameter
          csv_res = HTTP::Client.post(
            "#{server.base_url}/v1/sql?format=csv",
            headers: HTTP::Headers{"Content-Type" => "text/plain"},
            body: sql
          )
          csv_res.status_code.should eq(200)
          csv_res.content_type.should eq("text/csv")
          csv_lines = csv_res.body.lines.reject(&.empty?)
          csv_lines.should eq([
            "id,name,price,active",
            "1,Widget,19.5,true",
            "2,Gadget,42.0,false",
            "3,Gizmo,,true",
          ])

          # 4. Official Apache Arrow IPC Stream via Accept header, decoded directly with ArrowIpc.decode_stream
          arrow_res = HTTP::Client.post(
            "#{server.base_url}/v1/sql",
            headers: HTTP::Headers{
              "Content-Type" => "text/plain",
              "Accept"       => "application/vnd.apache.arrow.stream",
            },
            body: sql
          )
          arrow_res.status_code.should eq(200)
          arrow_res.content_type.should eq("application/vnd.apache.arrow.stream")

          decoded_schema, decoded_batches = Querious::ArrowIpc.decode_stream(arrow_res.body.to_slice, pool)
          begin
            decoded_schema.fields.map(&.name).should eq(["id", "name", "price", "active"])
            total_rows = decoded_batches.sum(&.row_count)
            total_rows.should eq(3)

            b = decoded_batches[0]
            ids = b["id"].as(Querious::Columnar::Int64Array)
            names = b["name"].as(Querious::Columnar::Utf8ViewArray)
            prices = b["price"].as(Querious::Columnar::Float64Array)
            actives = b["active"].as(Querious::Columnar::BooleanArray)

            [ids[0], ids[1], ids[2]].should eq([1_i64, 2_i64, 3_i64])
            [names[0], names[1], names[2]].should eq(["Widget", "Gadget", "Gizmo"])
            prices[0].should eq(19.5)
            prices[1].should eq(42.0)
            prices.null?(2).should be_true
            [actives[0], actives[1], actives[2]].should eq([true, false, true])
          ensure
            decoded_batches.each(&.release)
          end

          # Empty result set still returns schema in JSON and Arrow IPC Stream
          empty_res = HTTP::Client.post(
            "#{server.base_url}/v1/sql",
            headers: HTTP::Headers{"Content-Type" => "application/json"},
            body: {"sql" => "SELECT id, name FROM products WHERE id < 0", "format" => "arrow"}.to_json
          )
          empty_res.status_code.should eq(200)
          empty_schema, empty_batches = Querious::ArrowIpc.decode_stream(empty_res.body.to_slice, pool)
          begin
            empty_schema.fields.map(&.name).should eq(["id", "name"])
            empty_batches.sum(&.row_count).should eq(0)
          ensure
            empty_batches.each(&.release)
          end

          # All 5 queries were recorded in QueryRegistry
          registry.size.should eq(5)
        end
      ensure
        products_table.release
      end
    end
  end

  it "streams live EMIT CHANGES +I, -U, +U, -D deltas and watermarks over SSE GET /v1/stream" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("http-sse-spec", maximum: 2)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(Querious::StreamMessage).new(16)
      session.register_stream("orders", orders_schema, ch)

      ctx.spawn do
        # 1. Insert (east, 10.0) -> +I (east, total=10.0, cnt=1)
        ch.send(make_changelog_batch(orders_schema, pool, ["east"], [10.0]))
        # 2. Insert (east, 25.0) -> -U (10.0, 1), +U (35.0, 2)
        ch.send(make_changelog_batch(orders_schema, pool, ["east"], [25.0]))
        # 3. Emit an explicit event-time watermark
        ch.send(Querious::Watermark.new(1_700_000_000_000_000_000_i64))
        # 4. Retract (east, 25.0) -> -U (35.0, 2), +U (10.0, 1)
        ch.send(make_changelog_batch(orders_schema, pool, ["east"], [25.0], [Querious::ChangelogOp::Delete]))
        # 5. Retract (east, 10.0) -> -D (10.0, 1)
        ch.send(make_changelog_batch(orders_schema, pool, ["east"], [10.0], [Querious::ChangelogOp::Delete]))
        ch.send(Querious::EndOfStream.new)
      end

      with_server(session) do |server|
        sql = "SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM orders GROUP BY region EMIT CHANGES"
        url = "#{server.base_url}/v1/stream?sql=#{URI.encode_www_form(sql)}"

        deltas = [] of {String, String, Float64, Int64}
        watermarks = [] of Int64
        saw_done = false

        HTTP::Client.get(url) do |res|
          res.status_code.should eq(200)
          res.content_type.should eq("text/event-stream")
          res.headers["Cache-Control"]?.should eq("no-cache")

          current_event : String? = nil
          while line = res.body_io.gets
            if line.empty?
              current_event = nil
            elsif line.starts_with?("event:")
              current_event = line[6..].strip
            elsif line.starts_with?("data:")
              payload = JSON.parse(line[5..].strip)
              case current_event
              when "watermark"
                watermarks << payload["timestamp_ns"].as_i64
              when "done"
                saw_done = true
              else
                op = payload["op"].as_s
                row = payload["row"]
                deltas << {op, row["region"].as_s, row["total"].as_f, row["cnt"].as_i64}
              end
            end
          end
        end

        deltas.should eq([
          {"+I", "east", 10.0, 1_i64},
          {"-U", "east", 10.0, 1_i64},
          {"+U", "east", 35.0, 2_i64},
          {"-U", "east", 35.0, 2_i64},
          {"+U", "east", 10.0, 1_i64},
          {"-D", "east", 10.0, 1_i64},
        ])
        watermarks.should eq([1_700_000_000_000_000_000_i64])
        saw_done.should be_true
      end
    end
  end

  it "cancels SSE stream cleanly when HTTP client disconnects early with zero off-GC memory leaks" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("http-sse-cancel-spec", maximum: 2)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(Querious::StreamMessage).new(8)
      session.register_stream("live_sse_orders", orders_schema, ch)

      producer_done = Channel(Nil).new(1)
      ctx.spawn do
        begin
          20.times do |i|
            batch = make_changelog_batch(orders_schema, pool, ["south"], [(i + 1).to_f64])
            begin
              ch.send(batch)
            rescue Channel::ClosedError
              batch.release
              break
            end
            sleep 5.milliseconds
          end
        ensure
          producer_done.close
        end
      end

      with_server(session) do |server|
        sql = "SELECT region, SUM(amount) AS total FROM live_sse_orders GROUP BY region EMIT CHANGES"
        path = "/v1/stream?sql=#{URI.encode_www_form(sql)}"

        client = HTTP::Client.new("127.0.0.1", server.port)
        received = 0
        begin
          client.get(path) do |res|
            res.status_code.should eq(200)
            while line = res.body_io.gets
              if line.starts_with?("data:")
                received += 1
                if received >= 2
                  client.close
                  break
                end
              end
            end
          end
        rescue IO::Error | Socket::Error
        end
        received.should be >= 2
      end

      ch.close
      producer_done.receive?
      while (queued = ch.receive?)
        queued.release if queued.is_a?(Querious::Columnar::RecordBatch)
      end
    end
  end

  it "streams live EMIT CHANGES deltas over WebSocket GET /v1/ws and cancels cleanly on disconnect" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("http-ws-spec", maximum: 2)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(Querious::StreamMessage).new(16)
      session.register_stream("orders", orders_schema, ch)

      ctx.spawn do
        ch.send(make_changelog_batch(orders_schema, pool, ["west"], [15.0]))
        ch.send(make_changelog_batch(orders_schema, pool, ["west"], [5.0]))
        ch.send(make_changelog_batch(orders_schema, pool, ["west"], [5.0], [Querious::ChangelogOp::Delete]))
        ch.send(make_changelog_batch(orders_schema, pool, ["west"], [15.0], [Querious::ChangelogOp::Delete]))
        ch.send(Querious::EndOfStream.new)
      end

      with_server(session) do |server|
        sql = "SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM orders GROUP BY region EMIT CHANGES"
        ws_url = "ws://127.0.0.1:#{server.port}/v1/ws?sql=#{URI.encode_www_form(sql)}"

        deltas = [] of {String, String, Float64, Int64}
        saw_done = false

        ws = HTTP::WebSocket.new(URI.parse(ws_url))
        ws.on_message do |msg|
          parsed = JSON.parse(msg)
          if parsed["event"]?.try(&.as_s?) == "done"
            saw_done = true
          elsif op = parsed["op"]?.try(&.as_s?)
            row = parsed["row"]
            deltas << {op, row["region"].as_s, row["total"].as_f, row["cnt"].as_i64}
          end
        end
        ws.run

        deltas.should eq([
          {"+I", "west", 15.0, 1_i64},
          {"-U", "west", 15.0, 1_i64},
          {"+U", "west", 20.0, 2_i64},
          {"-U", "west", 20.0, 2_i64},
          {"+U", "west", 15.0, 1_i64},
          {"-D", "west", 15.0, 1_i64},
        ])
        saw_done.should be_true
      end

      # Also test early client close on an unbounded stream (verifies zero off-GC leaks!)
      live_ch = Channel(Querious::StreamMessage).new(8)
      session.register_stream("live_orders", orders_schema, live_ch)

      producer_done = Channel(Nil).new(1)
      ctx.spawn do
        begin
          10.times do |i|
            batch = make_changelog_batch(orders_schema, pool, ["north"], [(i + 1).to_f64])
            begin
              live_ch.send(batch)
            rescue Channel::ClosedError
              batch.release
              break
            end
            sleep 5.milliseconds
          end
        ensure
          producer_done.close
        end
      end

      with_server(session) do |server|
        sql = "SELECT region, SUM(amount) AS total FROM live_orders GROUP BY region EMIT CHANGES"
        ws_url = "ws://127.0.0.1:#{server.port}/v1/ws?sql=#{URI.encode_www_form(sql)}"

        received = 0
        ws = HTTP::WebSocket.new(URI.parse(ws_url))
        ws.on_message do |_msg|
          received += 1
          ws.close if received >= 2
        end
        ws.run
        received.should be >= 2
      end

      # Ensure producer fiber exited and any remaining queued batches in live_ch are released
      live_ch.close
      producer_done.receive?
      while (queued = live_ch.receive?)
        queued.release if queued.is_a?(Querious::Columnar::RecordBatch)
      end
    end
  end

  it "exposes Prometheus metrics at GET /metrics and returns 400 JSON errors without leaking memory" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      _, products_table = make_products_table(pool)
      session.register_table("products", products_table)
      registry = Querious::Metrics::QueryRegistry.new

      begin
        with_server(session, registry: registry) do |server|
          # Run a valid SQL query first
          ok = HTTP::Client.post(
            "#{server.base_url}/v1/sql",
            headers: HTTP::Headers{"Content-Type" => "application/json"},
            body: {"sql" => "SELECT COUNT(*) AS cnt FROM products"}.to_json
          )
          ok.status_code.should eq(200)
          JSON.parse(ok.body)["rows"][0]["cnt"].as_i64.should eq(3_i64)

          # Invalid SQL syntax -> 400 JSON error
          bad_sql = HTTP::Client.post(
            "#{server.base_url}/v1/sql",
            headers: HTTP::Headers{"Content-Type" => "application/json"},
            body: {"sql" => "SELECT FROM ???"}.to_json
          )
          bad_sql.status_code.should eq(400)
          bad_sql.content_type.should eq("application/json")
          JSON.parse(bad_sql.body)["error"].as_s.empty?.should be_false

          # Non-existent table -> 400 JSON error
          missing_tbl = HTTP::Client.post(
            "#{server.base_url}/v1/sql",
            headers: HTTP::Headers{"Content-Type" => "text/plain"},
            body: "SELECT * FROM does_not_exist"
          )
          missing_tbl.status_code.should eq(400)
          JSON.parse(missing_tbl.body)["error"].as_s.should contain("does_not_exist")

          # Unsupported format -> 400 JSON error
          bad_fmt = HTTP::Client.post(
            "#{server.base_url}/v1/sql",
            headers: HTTP::Headers{"Content-Type" => "application/json"},
            body: {"sql" => "SELECT * FROM products", "format" => "xml"}.to_json
          )
          bad_fmt.status_code.should eq(400)
          JSON.parse(bad_fmt.body)["error"].as_s.should contain("Unsupported")

          # Invalid SQL on SSE endpoint -> 400 JSON error
          bad_sse = HTTP::Client.get("#{server.base_url}/v1/stream?sql=#{URI.encode_www_form("SELECT * FROM nope")}")
          bad_sse.status_code.should eq(400)
          JSON.parse(bad_sse.body)["error"].as_s.should contain("nope")

          # Check Prometheus /metrics reflects completed & failed queries + memory pool metrics
          metrics_res = HTTP::Client.get("#{server.base_url}/metrics")
          metrics_res.status_code.should eq(200)
          metrics_res.headers["Content-Type"].should eq("text/plain; version=0.0.4")
          body = metrics_res.body
          body.should contain("querious_queries_total{state=\"completed\"} 1")
          body.should contain("querious_queries_total{state=\"failed\"} 2")
          body.should contain("querious_query_output_rows_total 1")
          body.should contain("querious_memory_pool_used_bytes")
          body.should contain("querious_memory_pool_live_allocations")
        end
      ensure
        products_table.release
      end
    end
  end
end

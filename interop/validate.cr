require "file_utils"
require "json"
require "process"
require "uri"
require "../src/querious-http-api"

record CurlResponse,
  status : Int32,
  headers : Hash(String, String),
  body : Bytes

def curl_request(
  curl_bin : String,
  method : String,
  url : String,
  headers : Hash(String, String) = {} of String => String,
  body : String? = nil,
  out_file : String? = nil,
) : CurlResponse
  header_file = File.tempname("querious_http_hdr")
  body_file = out_file || File.tempname("querious_http_body")

  args = [
    "-sS",
    "--max-time", "10",
    "-X", method,
    "-D", header_file,
    "-o", body_file,
    "-w", "%{http_code}",
  ]
  headers.each do |k, v|
    args << "-H" << "#{k}: #{v}"
  end
  if b = body
    args << "--data-binary" << b
  end
  args << url

  stdout = IO::Memory.new
  stderr = IO::Memory.new
  begin
    status = Process.run(curl_bin, args, output: stdout, error: stderr)
    unless status.success?
      raise "curl failed (exit #{status.exit_code}) for #{method} #{url}: #{stderr}"
    end
    http_code = stdout.to_s.strip.to_i32

    parsed_headers = {} of String => String
    if File.exists?(header_file)
      File.read_lines(header_file).each do |line|
        clean = line.rstrip("\r\n")
        if idx = clean.index(':')
          k = clean[0...idx].strip.downcase
          v = clean[(idx + 1)..].strip
          parsed_headers[k] = v
        end
      end
    end

    resp_bytes = File.exists?(body_file) ? File.read(body_file).to_slice.dup : Bytes.empty
    CurlResponse.new(http_code, parsed_headers, resp_bytes)
  ensure
    File.delete?(header_file)
    File.delete?(body_file) unless out_file
  end
end

def duckdb_query_json(duckdb_bin : String, sql : String) : Array(Hash(String, JSON::Any))
  stdout = IO::Memory.new
  stderr = IO::Memory.new
  status = Process.run(duckdb_bin, ["-json", "-c", sql], output: stdout, error: stderr)
  unless status.success?
    raise "DuckDB query failed (exit #{status.exit_code}): #{stderr}\nSQL: #{sql}"
  end
  raw = stdout.to_s.strip
  return [] of Hash(String, JSON::Any) if raw.empty? || raw == "[]"
  JSON.parse(raw).as_a.map(&.as_h)
end

def approx_eq?(a : Float64, b : Float64, tol : Float64 = 1e-6) : Bool
  diff = (a - b).abs
  scale = Math.max(1.0, Math.max(a.abs, b.abs))
  diff <= tol * scale
end

def assert_eq(label : String, actual, expected) : Nil
  unless actual == expected
    raise "[FAIL] #{label}: expected #{expected.inspect}, got #{actual.inspect}"
  end
end

def assert_true(label : String, cond : Bool, detail : String = "") : Nil
  unless cond
    raise "[FAIL] #{label}#{detail.empty? ? "" : ": #{detail}"}"
  end
end

def build_i64_array(vals : Array(Int64?), pool : Querious::Columnar::MemoryPool) : Querious::Columnar::ColumnArray
  b = Querious::Columnar::PrimitiveArrayBuilder(Int64).new(vals.size, pool: pool)
  vals.each { |v| v.nil? ? b.append_null : b.append(v) }
  b.finish
end

def build_f64_array(vals : Array(Float64?), pool : Querious::Columnar::MemoryPool) : Querious::Columnar::ColumnArray
  b = Querious::Columnar::PrimitiveArrayBuilder(Float64).new(vals.size, pool: pool)
  vals.each { |v| v.nil? ? b.append_null : b.append(v) }
  b.finish
end

def build_bool_array(vals : Array(Bool?), pool : Querious::Columnar::MemoryPool) : Querious::Columnar::ColumnArray
  b = Querious::Columnar::BooleanArrayBuilder.new(vals.size, pool: pool)
  vals.each { |v| v.nil? ? b.append_null : b.append(v) }
  b.finish
end

def build_str_array(vals : Array(String?), pool : Querious::Columnar::MemoryPool) : Querious::Columnar::ColumnArray
  b = Querious::Columnar::Utf8ViewArrayBuilder.new(vals.size, pool: pool)
  vals.each { |v| v.nil? ? b.append_null : b.append(v) }
  b.finish
end

curl_bin = Process.find_executable("curl") || raise "curl binary not found in PATH"
duckdb_bin = Process.find_executable("duckdb") || raise "duckdb binary not found in PATH"

puts "=== querious-http-api Live External Wire Validation (curl + DuckDB) ==="
puts "  curl:   #{curl_bin}"
puts "  DuckDB: #{duckdb_bin}"

work_dir = File.tempname("querious_http_api_interop")
Dir.mkdir_p(work_dir)

pool = Querious::Columnar::MemoryPool.new
auth_token = "interop-secret-token-42"
auth_headers = {"Authorization" => "Bearer #{auth_token}"}

begin
  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

  # Deterministic test table `orders` (10 rows, including NULLs, booleans, floats, strings)
  orders_rows = [
    {1_i64, "north", "widget", 10_i64, 12.5, true},
    {2_i64, "north", "gadget", 5_i64, 25.0, false},
    {3_i64, "south", "widget", 20_i64, 12.5, true},
    {4_i64, "south", "gizmo", 4_i64, 50.25, true},
    {5_i64, "east", "widget", 8_i64, 12.5, false},
    {6_i64, "east", "gadget", 12_i64, 25.0, true},
    {7_i64, "west", "gizmo", 2_i64, 50.25, false},
    {8_i64, "west", "widget", 15_i64, 12.5, true},
    {9_i64, "north", "gizmo", nil, 50.25, true},
    {10_i64, "south", nil, 6_i64, nil, nil},
  ]

  orders_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view),
    Querious::Columnar::Field.new("product", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("qty", Querious::Columnar::DataType.int64, nullable: true),
    Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("paid", Querious::Columnar::DataType.boolean, nullable: true),
  ])

  orders_batch = Querious::Columnar::RecordBatch.new(orders_schema, [
    build_i64_array(orders_rows.map { |r| r[0].as(Int64?) }, pool),
    build_str_array(orders_rows.map { |r| r[1].as(String?) }, pool),
    build_str_array(orders_rows.map { |r| r[2] }, pool),
    build_i64_array(orders_rows.map { |r| r[3] }, pool),
    build_f64_array(orders_rows.map { |r| r[4] }, pool),
    build_bool_array(orders_rows.map { |r| r[5] }, pool),
  ] of Querious::Columnar::ColumnArray, orders_rows.size)

  orders_tbl = session.register_batches("orders", orders_schema, [orders_batch])

  server = Querious::HttpApi::Server.new(
    session,
    host: "127.0.0.1",
    port: 0,
    auth_token: auth_token,
  )

  begin
    bound_port = server.start
    base = server.base_url
    puts "  Server listening on #{base} (port=#{bound_port})"

    # Expected aggregates over orders
    expected_count = 10_i64
    expected_qty_sum = 82_i64   # 10+5+20+4+8+12+2+15+6
    expected_price_sum = 250.75 # 12.5*4 + 25.0*2 + 50.25*3
    expected_paid_true = 6_i64

    # ----------------------------------------------------------------
    # 1. GET /health (public, no auth required)
    # ----------------------------------------------------------------
    puts "  [1/10] Testing GET /health..."
    r_health = curl_request(curl_bin, "GET", "#{base}/health")
    assert_eq("GET /health status", r_health.status, 200)
    assert_true("GET /health content-type", r_health.headers["content-type"]?.try(&.starts_with?("application/json")) == true)
    health_json = JSON.parse(String.new(r_health.body))
    assert_eq("GET /health status field", health_json["status"].as_s, "ok")
    assert_eq("GET /health version field", health_json["version"].as_s, Querious::HttpApi::VERSION)

    # ----------------------------------------------------------------
    # 2. Bearer Authentication (401 on missing / wrong token)
    # ----------------------------------------------------------------
    puts "  [2/10] Testing Bearer authentication (401 missing/invalid token)..."
    r_unauth = curl_request(curl_bin, "GET", "#{base}/v1/tables")
    assert_eq("GET /v1/tables unauthenticated status", r_unauth.status, 401)
    assert_true("401 WWW-Authenticate header", r_unauth.headers["www-authenticate"]?.try(&.includes?("Bearer")) == true)
    assert_true("401 JSON error body", JSON.parse(String.new(r_unauth.body))["error"]?.try(&.as_s?) != nil)

    r_bad_tok = curl_request(
      curl_bin,
      "POST",
      "#{base}/v1/sql",
      headers: {"Authorization" => "Bearer wrong-token", "Content-Type" => "application/json"},
      body: %({"sql":"SELECT 1"}),
    )
    assert_eq("POST /v1/sql wrong token status", r_bad_tok.status, 401)

    # ----------------------------------------------------------------
    # 3. GET /v1/tables
    # ----------------------------------------------------------------
    puts "  [3/10] Testing GET /v1/tables..."
    r_tables = curl_request(curl_bin, "GET", "#{base}/v1/tables", headers: auth_headers)
    assert_eq("GET /v1/tables status", r_tables.status, 200)
    assert_true("GET /v1/tables content-type", r_tables.headers["content-type"]?.try(&.starts_with?("application/json")) == true)
    tables_json = JSON.parse(String.new(r_tables.body))["tables"].as_a
    orders_meta = tables_json.find { |t| t["name"].as_s == "orders" } || raise "orders table missing from /v1/tables"
    col_names = orders_meta["columns"].as_a.map { |c| c["name"].as_s }
    assert_eq("GET /v1/tables orders columns", col_names, ["order_id", "region", "product", "qty", "price", "paid"])

    # ----------------------------------------------------------------
    # 4. POST /v1/sql -> JSON wire payload validated by DuckDB read_json_auto
    # ----------------------------------------------------------------
    puts "  [4/10] Testing POST /v1/sql (JSON) + DuckDB read_json_auto validation..."
    sql_all = "SELECT order_id, region, product, qty, price, paid FROM orders ORDER BY order_id"
    r_json = curl_request(
      curl_bin,
      "POST",
      "#{base}/v1/sql",
      headers: auth_headers.merge({"Content-Type" => "application/json"}),
      body: {"sql" => sql_all, "format" => "json"}.to_json,
    )
    assert_eq("POST /v1/sql JSON status", r_json.status, 200)
    assert_true("POST /v1/sql JSON content-type", r_json.headers["content-type"]?.try(&.starts_with?("application/json")) == true)
    parsed_json = JSON.parse(String.new(r_json.body))
    assert_eq("JSON row_count", parsed_json["row_count"].as_i64, expected_count)
    assert_eq("JSON schema size", parsed_json["schema"].as_a.size, 6)

    # Write extracted JSON rows array to temp file and validate with DuckDB read_json_auto
    json_rows_path = File.join(work_dir, "orders_rows.json")
    File.write(json_rows_path, parsed_json["rows"].to_json)

    d_json_agg = duckdb_query_json(
      duckdb_bin,
      "SELECT COUNT(*) AS cnt, CAST(SUM(qty) AS BIGINT) AS sum_qty, CAST(SUM(price) AS DOUBLE) AS sum_price, CAST(SUM(CASE WHEN paid THEN 1 ELSE 0 END) AS BIGINT) AS paid_cnt, typeof(order_id) AS t_id, typeof(price) AS t_price, typeof(paid) AS t_paid FROM read_json_auto('#{json_rows_path}') GROUP BY t_id, t_price, t_paid;"
    )
    assert_eq("DuckDB JSON agg row count", d_json_agg.size, 1)
    assert_eq("DuckDB JSON COUNT(*)", d_json_agg[0]["cnt"].as_i64, expected_count)
    assert_eq("DuckDB JSON SUM(qty)", d_json_agg[0]["sum_qty"].as_i64, expected_qty_sum)
    assert_true("DuckDB JSON SUM(price)", approx_eq?(d_json_agg[0]["sum_price"].as_f, expected_price_sum))
    assert_eq("DuckDB JSON paid count", d_json_agg[0]["paid_cnt"].as_i64, expected_paid_true)
    assert_eq("DuckDB JSON typeof(order_id)", d_json_agg[0]["t_id"].as_s, "BIGINT")
    assert_eq("DuckDB JSON typeof(price)", d_json_agg[0]["t_price"].as_s, "DOUBLE")
    assert_eq("DuckDB JSON typeof(paid)", d_json_agg[0]["t_paid"].as_s, "BOOLEAN")

    # ----------------------------------------------------------------
    # 5. POST /v1/sql -> NDJSON wire payload validated directly by DuckDB read_json_auto
    # ----------------------------------------------------------------
    puts "  [5/10] Testing POST /v1/sql (NDJSON) + DuckDB read_json_auto validation..."
    ndjson_path = File.join(work_dir, "orders.ndjson")
    r_ndjson = curl_request(
      curl_bin,
      "POST",
      "#{base}/v1/sql?format=ndjson",
      headers: auth_headers.merge({"Content-Type" => "text/plain"}),
      body: sql_all,
      out_file: ndjson_path,
    )
    assert_eq("POST /v1/sql NDJSON status", r_ndjson.status, 200)
    assert_true("POST /v1/sql NDJSON content-type", r_ndjson.headers["content-type"]?.try(&.starts_with?("application/x-ndjson")) == true)
    assert_eq("NDJSON line count", File.read_lines(ndjson_path).size, expected_count.to_i32)

    d_ndjson_agg = duckdb_query_json(
      duckdb_bin,
      "SELECT COUNT(*) AS cnt, CAST(SUM(qty) AS BIGINT) AS sum_qty, CAST(SUM(price) AS DOUBLE) AS sum_price, COUNT(product) AS non_null_prod FROM read_json_auto('#{ndjson_path}', format='newline_delimited');"
    )
    assert_eq("DuckDB NDJSON COUNT(*)", d_ndjson_agg[0]["cnt"].as_i64, expected_count)
    assert_eq("DuckDB NDJSON SUM(qty)", d_ndjson_agg[0]["sum_qty"].as_i64, expected_qty_sum)
    assert_true("DuckDB NDJSON SUM(price)", approx_eq?(d_ndjson_agg[0]["sum_price"].as_f, expected_price_sum))
    assert_eq("DuckDB NDJSON COUNT(product)", d_ndjson_agg[0]["non_null_prod"].as_i64, 9_i64)

    # Also test GROUP BY query over NDJSON via Accept header
    ndjson_grp_path = File.join(work_dir, "region_agg.ndjson")
    sql_grp = "SELECT region, COUNT(*) AS cnt, SUM(qty) AS total_qty FROM orders GROUP BY region ORDER BY region"
    r_ndjson_grp = curl_request(
      curl_bin,
      "POST",
      "#{base}/v1/sql",
      headers: auth_headers.merge({"Accept" => "application/x-ndjson", "Content-Type" => "text/plain"}),
      body: sql_grp,
      out_file: ndjson_grp_path,
    )
    assert_eq("POST /v1/sql NDJSON Accept status", r_ndjson_grp.status, 200)
    d_grp = duckdb_query_json(
      duckdb_bin,
      "SELECT region, cnt, total_qty FROM read_json_auto('#{ndjson_grp_path}', format='newline_delimited') ORDER BY region;"
    )
    assert_eq("DuckDB NDJSON GROUP BY regions", d_grp.map { |r| r["region"].as_s }, ["east", "north", "south", "west"])
    assert_eq("DuckDB NDJSON GROUP BY total_qty", d_grp.map { |r| r["total_qty"].as_i64 }, [20_i64, 15_i64, 30_i64, 17_i64])

    # ----------------------------------------------------------------
    # 6. POST /v1/sql -> CSV wire payload validated directly by DuckDB read_csv_auto
    # ----------------------------------------------------------------
    puts "  [6/10] Testing POST /v1/sql (CSV) + DuckDB read_csv_auto validation..."
    csv_path = File.join(work_dir, "orders.csv")
    r_csv = curl_request(
      curl_bin,
      "POST",
      "#{base}/v1/sql?format=csv",
      headers: auth_headers.merge({"Content-Type" => "application/json"}),
      body: {"sql" => sql_all}.to_json,
      out_file: csv_path,
    )
    assert_eq("POST /v1/sql CSV status", r_csv.status, 200)
    assert_true("POST /v1/sql CSV content-type", r_csv.headers["content-type"]?.try(&.starts_with?("text/csv")) == true)

    d_csv_agg = duckdb_query_json(
      duckdb_bin,
      "SELECT COUNT(*) AS cnt, CAST(SUM(qty) AS BIGINT) AS sum_qty, CAST(SUM(price) AS DOUBLE) AS sum_price, CAST(SUM(CASE WHEN paid THEN 1 ELSE 0 END) AS BIGINT) AS paid_cnt, typeof(order_id) AS t_id, typeof(price) AS t_price, typeof(paid) AS t_paid FROM read_csv_auto('#{csv_path}', header=true) GROUP BY t_id, t_price, t_paid;"
    )
    assert_eq("DuckDB CSV agg row count", d_csv_agg.size, 1)
    assert_eq("DuckDB CSV COUNT(*)", d_csv_agg[0]["cnt"].as_i64, expected_count)
    assert_eq("DuckDB CSV SUM(qty)", d_csv_agg[0]["sum_qty"].as_i64, expected_qty_sum)
    assert_true("DuckDB CSV SUM(price)", approx_eq?(d_csv_agg[0]["sum_price"].as_f, expected_price_sum))
    assert_eq("DuckDB CSV paid count", d_csv_agg[0]["paid_cnt"].as_i64, expected_paid_true)
    assert_eq("DuckDB CSV typeof(order_id)", d_csv_agg[0]["t_id"].as_s, "BIGINT")
    assert_eq("DuckDB CSV typeof(price)", d_csv_agg[0]["t_price"].as_s, "DOUBLE")
    assert_eq("DuckDB CSV typeof(paid)", d_csv_agg[0]["t_paid"].as_s, "BOOLEAN")

    # ----------------------------------------------------------------
    # 7. POST /v1/sql -> Apache Arrow IPC Stream wire payload
    # ----------------------------------------------------------------
    puts "  [7/10] Testing POST /v1/sql (Arrow IPC Stream)..."
    arrow_path = File.join(work_dir, "orders.arrows")
    r_arrow = curl_request(
      curl_bin,
      "POST",
      "#{base}/v1/sql",
      headers: auth_headers.merge({
        "Content-Type" => "application/json",
        "Accept"       => "application/vnd.apache.arrow.stream",
      }),
      body: {"sql" => sql_all}.to_json,
      out_file: arrow_path,
    )
    assert_eq("POST /v1/sql Arrow status", r_arrow.status, 200)
    assert_true("POST /v1/sql Arrow content-type", r_arrow.headers["content-type"]?.try(&.starts_with?("application/vnd.apache.arrow.stream")) == true)
    assert_true("Arrow IPC payload non-empty", r_arrow.body.size >= 16)
    # Arrow IPC stream begins with continuation token 0xFFFFFFFF
    assert_eq("Arrow IPC continuation marker", r_arrow.body[0, 4], Bytes[0xFF, 0xFF, 0xFF, 0xFF])

    arrow_rows = 0_i64
    arrow_qty_sum = 0_i64
    arrow_price_sum = 0.0
    File.open(arrow_path, "rb") do |io|
      reader = Querious::ArrowIpc::StreamReader.new(io)
      ipc_schema = reader.read_schema
      assert_eq("Arrow IPC schema fields", ipc_schema.fields.map(&.name), ["order_id", "region", "product", "qty", "price", "paid"])
      while batch = reader.read_batch(pool)
        begin
          arrow_rows += batch.row_count.to_i64
          qty_col = batch[3].as(Querious::Columnar::Int64Array)
          price_col = batch[4].as(Querious::Columnar::Float64Array)
          batch.row_count.times do |i|
            arrow_qty_sum += qty_col.raw_value(i) unless qty_col.null?(i)
            arrow_price_sum += price_col.raw_value(i) unless price_col.null?(i)
          end
        ensure
          batch.release
        end
      end
    end
    assert_eq("Arrow IPC decoded row count", arrow_rows, expected_count)
    assert_eq("Arrow IPC decoded SUM(qty)", arrow_qty_sum, expected_qty_sum)
    assert_true("Arrow IPC decoded SUM(price)", approx_eq?(arrow_price_sum, expected_price_sum))

    # ----------------------------------------------------------------
    # 8. GET /v1/stream (Server-Sent Events)
    # ----------------------------------------------------------------
    puts "  [8/10] Testing GET /v1/stream (SSE)..."
    sse_sql = URI.encode_www_form("SELECT order_id, region FROM orders WHERE region = 'north' ORDER BY order_id")
    r_sse = curl_request(curl_bin, "GET", "#{base}/v1/stream?sql=#{sse_sql}", headers: auth_headers)
    assert_eq("GET /v1/stream status", r_sse.status, 200)
    assert_true("GET /v1/stream content-type", r_sse.headers["content-type"]?.try(&.starts_with?("text/event-stream")) == true)
    sse_text = String.new(r_sse.body)
    assert_true("SSE contains event: done", sse_text.includes?("event: done"))
    sse_data_lines = sse_text.lines.select(&.starts_with?("data: {")).reject { |l| l == "data: {}" }
    assert_eq("SSE row event count", sse_data_lines.size, 3)
    sse_ids = sse_data_lines.map { |l| JSON.parse(l["data: ".size..])["row"]["order_id"].as_i64 }
    assert_eq("SSE row order_ids", sse_ids, [1_i64, 2_i64, 9_i64])

    # ----------------------------------------------------------------
    # 9. GET /metrics (Prometheus exposition)
    # ----------------------------------------------------------------
    puts "  [9/10] Testing GET /metrics (Prometheus exposition)..."
    r_metrics = curl_request(curl_bin, "GET", "#{base}/metrics", headers: auth_headers)
    assert_eq("GET /metrics status", r_metrics.status, 200)
    assert_true("GET /metrics content-type", r_metrics.headers["content-type"]?.try(&.includes?("text/plain")) == true)
    metrics_body = String.new(r_metrics.body)
    assert_true("Prometheus metrics non-empty", metrics_body.bytesize > 0)
    assert_true("Prometheus metrics contains querious_", metrics_body.includes?("querious_"))

    # ----------------------------------------------------------------
    # 10. Error Handling (400 / 404 / 405) & Post-Error Server Health
    # ----------------------------------------------------------------
    puts "  [10/10] Testing 4xx error responses & post-error server health..."
    r_bad_sql = curl_request(
      curl_bin,
      "POST",
      "#{base}/v1/sql",
      headers: auth_headers.merge({"Content-Type" => "application/json"}),
      body: %({"sql":"SELECT * FROM nonexistent_table_xyz"}),
    )
    assert_true("Invalid SQL returns 4xx", r_bad_sql.status >= 400 && r_bad_sql.status < 500, "got #{r_bad_sql.status}")
    assert_true("Invalid SQL content-type JSON", r_bad_sql.headers["content-type"]?.try(&.starts_with?("application/json")) == true)
    assert_true("Invalid SQL JSON error field", JSON.parse(String.new(r_bad_sql.body))["error"]?.try(&.as_s?) != nil)

    r_syntax_err = curl_request(
      curl_bin,
      "POST",
      "#{base}/v1/sql",
      headers: auth_headers.merge({"Content-Type" => "application/json"}),
      body: {"sql" => "SELEC BROKEN SYNTAX ((("}.to_json,
    )
    assert_eq("Syntax error returns 400", r_syntax_err.status, 400)
    assert_true("Syntax error JSON error field", JSON.parse(String.new(r_syntax_err.body))["error"]?.try(&.as_s?) != nil)

    r_not_found = curl_request(curl_bin, "GET", "#{base}/v1/does-not-exist", headers: auth_headers)
    assert_eq("Unknown route returns 404", r_not_found.status, 404)
    assert_true("404 JSON error field", JSON.parse(String.new(r_not_found.body))["error"]?.try(&.as_s?) != nil)

    r_bad_method = curl_request(curl_bin, "GET", "#{base}/v1/sql", headers: auth_headers)
    assert_eq("GET /v1/sql returns 405", r_bad_method.status, 405)

    # Confirm server remains completely healthy on subsequent curl requests
    r_health_after = curl_request(curl_bin, "GET", "#{base}/health")
    assert_eq("Post-error GET /health status", r_health_after.status, 200)

    r_sql_after = curl_request(
      curl_bin,
      "POST",
      "#{base}/v1/sql",
      headers: auth_headers.merge({"Content-Type" => "application/json"}),
      body: %({"sql":"SELECT COUNT(*) AS cnt FROM orders"}),
    )
    assert_eq("Post-error POST /v1/sql status", r_sql_after.status, 200)
    assert_eq("Post-error COUNT(*)", JSON.parse(String.new(r_sql_after.body))["rows"][0]["cnt"].as_i64, expected_count)
  ensure
    server.stop
    orders_tbl.release
  end

  unless pool.used_bytes == 0_i64 && pool.live_allocations == 0_i64
    raise "MemoryPool leak detected: used_bytes=#{pool.used_bytes}, live_allocations=#{pool.live_allocations}"
  end
  puts "  [PASS] All 10 live HTTP/TCP curl + DuckDB wire validation suites passed!"
  puts "  [PASS] Zero MemoryPool leaks (used_bytes=0, live_allocations=0)"
ensure
  FileUtils.rm_rf(work_dir)
end

puts "PASS: querious-http-api live curl + DuckDB wire validation succeeded!"

require "crypto/subtle"
require "http/server"
require "http/web_socket"
require "json"
require "socket"
require "querious-engine"
require "querious-metrics"
require "querious-connectors"
require "querious-arrow-ipc"
require "querious-otel"

module Querious
  module HttpApi
    VERSION = "0.1.0"

    # Supported output encodings for `POST /v1/sql`.
    enum OutputFormat : UInt8
      Json
      Ndjson
      Csv
      ArrowStream
    end

    # Lightweight adapter wrapping an already-materialized array of `RecordBatch`es
    # as a `RecordBatchStream` for streaming writers such as `IOFormat::CsvWriter`.
    #
    # Transfers ownership of each yielded batch to the consumer; any unconsumed
    # batches are deterministically released on `#close`.
    private class BatchArrayStream < RecordBatchStream
      getter schema : Columnar::Schema

      @batches : Array(Columnar::RecordBatch?)
      @index = 0
      @closed = false

      def initialize(@schema : Columnar::Schema, batches : Array(Columnar::RecordBatch))
        @batches = Array(Columnar::RecordBatch?).new(batches.size) { |i| batches[i] }
      end

      def next_message : StreamMessage
        return EndOfStream.new if @closed

        while @index < @batches.size
          batch = @batches[@index]
          @batches[@index] = nil
          @index += 1
          return batch if batch
        end

        @closed = true
        EndOfStream.new
      end

      def close : Nil
        return if @closed
        @closed = true
        while @index < @batches.size
          if batch = @batches[@index]
            @batches[@index] = nil
            batch.release
          end
          @index += 1
        end
      end
    end

    # Tracks an active SSE or WebSocket streaming query so `#stop` can cancel and
    # wait for deterministic cleanup of all off-GC buffers.
    private class ActiveStream
      getter cancellation : CancellationToken
      getter stream : RecordBatchStream
      getter done : Channel(Nil)

      def initialize(@cancellation : CancellationToken, @stream : RecordBatchStream)
        @done = Channel(Nil).new(1)
      end

      def cancel : Nil
        @cancellation.cancel
        @stream.close
      end

      def mark_done : Nil
        @done.close
      end
    end

    # HTTP, Server-Sent Events (SSE), and WebSocket Query & Streaming SQL API Server
    # with built-in Prometheus `/metrics` exposition over Crystal stdlib `HTTP::Server`.
    #
    # Endpoints:
    # - `GET /health` -> `200 OK` JSON status & version
    # - `GET /v1/tables` -> `200 OK` JSON catalog/schema/table & column listing
    # - `GET /metrics` -> `200 OK` Prometheus text exposition (`0.0.4`)
    # - `POST /v1/sql` -> executes SQL (JSON, NDJSON, CSV, or Apache Arrow IPC Stream)
    # - `GET /v1/stream?sql=...` -> Server-Sent Events live rows / `EMIT CHANGES` deltas
    # - `GET /v1/ws?sql=...` -> WebSocket live rows / `EMIT CHANGES` deltas
    class Server
      getter session : Querious::Session
      getter host : String
      getter registry : Metrics::QueryRegistry
      getter auth_token : String?

      @configured_port : Int32
      @bound_port : Int32 = 0
      @server : HTTP::Server? = nil
      @ws_handler : HTTP::WebSocketHandler? = nil
      @running = Atomic(Bool).new(false)
      @stopped = Atomic(Bool).new(false)
      @active_mutex = Mutex.new
      @active_streams = [] of ActiveStream

      def initialize(
        @session : Querious::Session,
        @host : String = "127.0.0.1",
        port : Int32 = 0,
        @registry : Metrics::QueryRegistry = Metrics::QueryRegistry.new,
        @auth_token : String? = nil,
      )
        @configured_port = port
      end

      def port : Int32
        @bound_port > 0 ? @bound_port : @configured_port
      end

      def base_url : String
        "http://#{@host}:#{port}"
      end

      def running? : Bool
        @running.get && !@stopped.get
      end

      # Binds the HTTP listener synchronously so `#port` and `#base_url` are
      # immediately known, then spawns the accept loop in a background fiber.
      # Returns the bound TCP port.
      def start : Int32
        return port if @running.swap(true)
        @stopped.set(false)

        @ws_handler = HTTP::WebSocketHandler.new do |ws, ctx|
          handle_ws_session(ws, ctx)
        end

        server = HTTP::Server.new do |context|
          handle_request(context)
        end

        address = server.bind_tcp(@host, @configured_port)
        @bound_port = address.port
        @server = server

        spawn do
          begin
            server.listen
          rescue IO::Error | Socket::Error
          ensure
            @running.set(false)
          end
        end

        Fiber.yield
        @bound_port
      end

      # Stops the HTTP server cleanly, cancels all active streaming queries,
      # and waits for their deterministic off-GC buffer cleanup to complete.
      # Safe to call multiple times.
      def stop : Nil
        return if @stopped.swap(true)
        @running.set(false)

        if srv = @server
          @server = nil
          begin
            srv.close
          rescue IO::Error | Socket::Error
          end
        end

        streams = @active_mutex.synchronize { @active_streams.dup }
        streams.each(&.cancel)

        # Wait briefly for every active streaming handler to run its `ensure` block
        # and release all off-GC RecordBatches.
        streams.each do |active|
          select
          when active.done.receive?
          when timeout(2.seconds)
          end
        end
      end

      private def handle_request(context : HTTP::Server::Context) : Nil
        req = context.request
        res = context.response
        path = req.path
        method = req.method

        # Public health check endpoint
        if path == "/health"
          unless method == "GET"
            write_json_error(res, HTTP::Status::METHOD_NOT_ALLOWED, "Method Not Allowed")
            return
          end
          res.status = HTTP::Status::OK
          res.content_type = "application/json"
          JSON.build(res) do |json|
            json.object do
              json.field "status", "ok"
              json.field "version", VERSION
            end
          end
          return
        end

        # Optional Bearer token authentication for all API & metrics endpoints
        unless authorized?(req)
          res.headers["WWW-Authenticate"] = "Bearer"
          write_json_error(res, HTTP::Status::UNAUTHORIZED, "Unauthorized")
          return
        end

        case path
        when "/v1/tables"
          unless method == "GET"
            write_json_error(res, HTTP::Status::METHOD_NOT_ALLOWED, "Method Not Allowed")
            return
          end
          handle_tables(res)
        when "/metrics"
          unless method == "GET"
            write_json_error(res, HTTP::Status::METHOD_NOT_ALLOWED, "Method Not Allowed")
            return
          end
          handle_metrics(res)
        when "/v1/sql"
          unless method == "POST"
            write_json_error(res, HTTP::Status::METHOD_NOT_ALLOWED, "Method Not Allowed")
            return
          end
          handle_sql(req, res)
        when "/v1/stream"
          unless method == "GET"
            write_json_error(res, HTTP::Status::METHOD_NOT_ALLOWED, "Method Not Allowed")
            return
          end
          handle_sse_stream(req, res)
        when "/v1/ws"
          unless method == "GET"
            write_json_error(res, HTTP::Status::METHOD_NOT_ALLOWED, "Method Not Allowed")
            return
          end
          handle_ws_upgrade(context)
        else
          write_json_error(res, HTTP::Status::NOT_FOUND, "Not Found")
        end
      end

      private def authorized?(req : HTTP::Request) : Bool
        expected = @auth_token
        return true unless expected

        header = req.headers["Authorization"]?
        return false unless header

        prefix = "Bearer "
        return false unless header.starts_with?(prefix)
        provided = header[prefix.bytesize..]
        return false unless provided.bytesize == expected.bytesize

        Crypto::Subtle.constant_time_compare(provided.to_slice, expected.to_slice)
      end

      private def handle_tables(res : HTTP::Server::Response) : Nil
        entries = [] of {String, String, String, TableProvider}
        @session.each_catalog do |cat_name, cat|
          cat.schema_names.each do |sch_name|
            sch = cat.schema?(sch_name)
            next unless sch
            sch.table_names.each do |tbl_name|
              tbl = sch.table?(tbl_name)
              next unless tbl
              entries << {cat_name, sch_name, tbl_name, tbl}
            end
          end
        end
        entries.sort_by! { |e| {e[0], e[1], e[2]} }

        res.status = HTTP::Status::OK
        res.content_type = "application/json"
        JSON.build(res) do |json|
          json.object do
            json.field "tables" do
              json.array do
                entries.each do |(cat_name, sch_name, tbl_name, tbl)|
                  json.object do
                    json.field "catalog", cat_name
                    json.field "schema", sch_name
                    json.field "name", tbl_name
                    json.field "boundedness", tbl.boundedness.to_s
                    json.field "columns" do
                      write_schema_json(json, tbl.schema)
                    end
                  end
                end
              end
            end
          end
        end
      end

      private def handle_metrics(res : HTTP::Server::Response) : Nil
        res.status = HTTP::Status::OK
        res.content_type = "text/plain; version=0.0.4"
        res.print(Otel::PrometheusExporter.render(@registry, @session.memory_pool))
      end

      private def handle_sql(req : HTTP::Request, res : HTTP::Server::Response) : Nil
        raw_body = if io = req.body
                     io.gets_to_end
                   else
                     ""
                   end

        sql : String? = nil
        body_format : String? = nil

        content_type = (req.headers["Content-Type"]? || "").split(';', 2)[0].strip.downcase
        trimmed = raw_body.strip

        if content_type == "application/json" || (content_type.empty? && trimmed.starts_with?('{'))
          begin
            parsed = JSON.parse(raw_body)
            unless obj = parsed.as_h?
              write_json_error(res, HTTP::Status::BAD_REQUEST, "JSON request body must be an object")
              return
            end
            sql_any = obj["sql"]?
            sql = sql_any ? sql_any.as_s? : nil
            if fmt_any = obj["format"]?
              body_format = fmt_any.as_s?
            end
          rescue ex : JSON::ParseException
            if content_type == "application/json"
              write_json_error(res, HTTP::Status::BAD_REQUEST, "Invalid JSON body: #{ex.message}")
              return
            else
              sql = raw_body
            end
          end
        else
          sql = raw_body
        end

        query = sql.try(&.strip)
        if query.nil? || query.empty?
          write_json_error(res, HTTP::Status::BAD_REQUEST, "Missing SQL query")
          return
        end

        format = resolve_output_format(body_format, req.query_params["format"]?, req.headers["Accept"]?)
        unless format
          requested = body_format || req.query_params["format"]? || req.headers["Accept"]? || ""
          write_json_error(res, HTTP::Status::BAD_REQUEST, "Unsupported output format: #{requested}")
          return
        end

        batches : Array(Columnar::RecordBatch)? = nil
        begin
          result_batches, _explain, _rec = @registry.execute_with_metrics(@session, query)
          batches = result_batches

          schema = if !result_batches.empty?
                     result_batches[0].schema
                   else
                     @session.sql(query).schema
                   end

          case format
          when OutputFormat::Json
            payload = String.build do |io|
              write_sql_json(io, schema, result_batches)
            end
            res.status = HTTP::Status::OK
            res.content_type = "application/json"
            res.print(payload)
          when OutputFormat::Ndjson
            payload = String.build do |io|
              result_batches.each do |batch|
                Connectors::NdjsonCodec.write_batch(io, batch)
              end
            end
            res.status = HTTP::Status::OK
            res.content_type = "application/x-ndjson"
            res.print(payload)
          when OutputFormat::Csv
            # Transfer batch ownership into BatchArrayStream so CsvWriter releases each
            # batch deterministically as it streams; clear local reference to avoid double-release.
            batch_stream = BatchArrayStream.new(schema, result_batches)
            batches = nil
            payload = begin
              String.build do |io|
                IOFormat::CsvWriter.write_stream(batch_stream, io)
              end
            ensure
              batch_stream.close
            end
            res.status = HTTP::Status::OK
            res.content_type = "text/csv"
            res.print(payload)
          when OutputFormat::ArrowStream
            bytes = ArrowIpc::StreamWriter.encode_stream(schema, result_batches, @session.memory_pool)
            res.status = HTTP::Status::OK
            res.content_type = "application/vnd.apache.arrow.stream"
            res.content_length = bytes.size.to_i64
            res.write(bytes)
          end
        rescue ex : Querious::Error | ArgumentError | KeyError
          write_json_error(res, HTTP::Status::BAD_REQUEST, ex.message || ex.class.name)
        ensure
          if b = batches
            b.each(&.release)
            b.clear
          end
        end
      end

      private def handle_sse_stream(req : HTTP::Request, res : HTTP::Server::Response) : Nil
        sql = req.query_params["sql"]?.try(&.strip)
        if sql.nil? || sql.empty?
          write_json_error(res, HTTP::Status::BAD_REQUEST, "Missing sql query parameter")
          return
        end

        cancellation = CancellationToken.new
        stream = begin
          logical = @session.sql(sql)
          @session.execute_stream(logical, cancellation)
        rescue ex : Querious::Error | ArgumentError | KeyError
          write_json_error(res, HTTP::Status::BAD_REQUEST, ex.message || ex.class.name)
          return
        end

        active = register_active_stream(cancellation, stream)

        res.status = HTTP::Status::OK
        res.content_type = "text/event-stream"
        res.headers["Cache-Control"] = "no-cache"
        res.headers["Connection"] = "keep-alive"
        res.headers["X-Accel-Buffering"] = "no"

        begin
          res.flush

          stream.each_message do |msg|
            break if cancellation.cancelled?

            case msg
            when Columnar::RecordBatch
              begin
                write_sse_batch(res, msg)
                res.flush
              ensure
                msg.release
              end
            when Watermark
              unless msg.max?
                res << "event: watermark\ndata: {\"timestamp_ns\":" << msg.timestamp << "}\n\n"
                res.flush
              end
            end
          end

          unless cancellation.cancelled?
            res << "event: done\ndata: {}\n\n"
            res.flush
          end
        rescue IO::Error | Socket::Error
          # HTTP client disconnected: immediately cancel upstream streaming query.
          cancellation.cancel
        rescue ex : Querious::Error | ArgumentError
          unless cancellation.cancelled?
            begin
              res << "event: error\ndata: "
              JSON.build(res) do |json|
                json.object { json.field "error", ex.message || ex.class.name }
              end
              res << "\n\n"
              res.flush
            rescue IO::Error | Socket::Error
            end
          end
        ensure
          cancellation.cancel
          stream.close
          unregister_active_stream(active)
        end
      end

      private def handle_ws_upgrade(context : HTTP::Server::Context) : Nil
        req = context.request
        res = context.response

        sql = req.query_params["sql"]?.try(&.strip)
        if sql.nil? || sql.empty?
          write_json_error(res, HTTP::Status::BAD_REQUEST, "Missing sql query parameter")
          return
        end

        upgrade = req.headers["Upgrade"]?
        unless upgrade && upgrade.compare("websocket", case_insensitive: true) == 0 &&
               req.headers.includes_word?("Connection", "Upgrade")
          write_json_error(res, HTTP::Status::UPGRADE_REQUIRED, "WebSocket upgrade required")
          return
        end

        if handler = @ws_handler
          handler.call(context)
        else
          write_json_error(res, HTTP::Status::INTERNAL_SERVER_ERROR, "WebSocket handler not initialized")
        end
      end

      private def handle_ws_session(ws : HTTP::WebSocket, context : HTTP::Server::Context) : Nil
        sql = context.request.query_params["sql"]?.try(&.strip) || ""
        cancellation = CancellationToken.new
        closed = Atomic(Bool).new(false)

        stream = begin
          logical = @session.sql(sql)
          @session.execute_stream(logical, cancellation)
        rescue ex : Querious::Error | ArgumentError | KeyError
          begin
            ws.send({"event" => "error", "error" => ex.message || ex.class.name}.to_json)
            ws.close(HTTP::WebSocket::CloseCode::NormalClosure, "query error")
          rescue IO::Error | Socket::Error
          end
          return
        end

        active = register_active_stream(cancellation, stream)

        ws.on_close do
          closed.set(true)
          cancellation.cancel
          stream.close
        end

        spawn do
          begin
            stream.each_message do |msg|
              break if closed.get || cancellation.cancelled?

              case msg
              when Columnar::RecordBatch
                begin
                  send_ws_batch(ws, msg, closed, cancellation)
                ensure
                  msg.release
                end
              when Watermark
                unless msg.max? || closed.get || cancellation.cancelled?
                  ws.send(%({"event":"watermark","timestamp_ns":#{msg.timestamp}}))
                end
              end
            end

            unless closed.get || cancellation.cancelled?
              ws.send(%({"event":"done"}))
              closed.set(true)
              ws.close(HTTP::WebSocket::CloseCode::NormalClosure, "done")
            end
          rescue IO::Error | Socket::Error
            closed.set(true)
            cancellation.cancel
          rescue ex : Querious::Error | ArgumentError
            unless closed.get
              begin
                ws.send({"event" => "error", "error" => ex.message || ex.class.name}.to_json)
                closed.set(true)
                ws.close(HTTP::WebSocket::CloseCode::InternalServerError, "query error")
              rescue IO::Error | Socket::Error
              end
            end
          ensure
            closed.set(true)
            cancellation.cancel
            stream.close
            unregister_active_stream(active)
          end
        end
      end

      private def register_active_stream(
        cancellation : CancellationToken,
        stream : RecordBatchStream,
      ) : ActiveStream
        active = ActiveStream.new(cancellation, stream)
        @active_mutex.synchronize { @active_streams << active }
        active
      end

      private def unregister_active_stream(active : ActiveStream) : Nil
        @active_mutex.synchronize { @active_streams.delete(active) }
        active.mark_done
      end

      private def resolve_output_format(
        body_format : String?,
        query_format : String?,
        accept_header : String?,
      ) : OutputFormat?
        explicit = body_format.try(&.strip)
        explicit = nil if explicit && explicit.empty?

        if explicit.nil?
          qf = query_format.try(&.strip)
          explicit = qf unless qf.nil? || qf.empty?
        end

        if explicit
          return parse_format_token(explicit)
        end

        if accept = accept_header
          accept.split(',') do |part|
            media = part.split(';', 2)[0].strip.downcase
            next if media.empty? || media == "*/*" || media == "application/*" || media == "text/*"
            if fmt = parse_format_token(media)
              return fmt
            end
          end
        end

        OutputFormat::Json
      end

      private def parse_format_token(raw : String) : OutputFormat?
        case raw.strip.downcase
        when "json", "application/json"
          OutputFormat::Json
        when "ndjson", "jsonl", "application/x-ndjson", "application/ndjson"
          OutputFormat::Ndjson
        when "csv", "text/csv"
          OutputFormat::Csv
        when "arrow", "arrow-stream", "application/vnd.apache.arrow.stream"
          OutputFormat::ArrowStream
        else
          nil
        end
      end

      private def write_json_error(
        res : HTTP::Server::Response,
        status : HTTP::Status,
        message : String,
      ) : Nil
        res.status = status
        res.content_type = "application/json"
        JSON.build(res) do |json|
          json.object do
            json.field "error", message
          end
        end
      end

      private def write_sql_json(
        io : IO,
        schema : Columnar::Schema,
        batches : Array(Columnar::RecordBatch),
      ) : Nil
        total_rows = 0_i64
        batches.each { |b| total_rows += b.row_count.to_i64 }

        JSON.build(io) do |json|
          json.object do
            json.field "schema" do
              write_schema_json(json, schema)
            end
            json.field "rows" do
              json.array do
                batches.each do |batch|
                  each_logical_row(batch) do |r|
                    write_row_object(json, batch, r)
                  end
                end
              end
            end
            json.field "row_count", total_rows
          end
        end
      end

      private def write_schema_json(json : JSON::Builder, schema : Columnar::Schema) : Nil
        json.array do
          schema.fields.each do |field|
            json.object do
              json.field "name", field.name
              json.field "type", field.data_type.to_s
              json.field "nullable", field.nullable?
            end
          end
        end
      end

      private def write_sse_batch(io : IO, batch : Columnar::RecordBatch) : Nil
        each_logical_row(batch) do |r|
          io << "data: "
          write_changelog_event_json(io, batch, r)
          io << "\n\n"
        end
      end

      private def send_ws_batch(
        ws : HTTP::WebSocket,
        batch : Columnar::RecordBatch,
        closed : Atomic(Bool),
        cancellation : CancellationToken,
      ) : Nil
        each_logical_row(batch) do |r|
          break if closed.get || cancellation.cancelled?
          payload = String.build { |io| write_changelog_event_json(io, batch, r) }
          ws.send(payload)
        end
      end

      private def write_changelog_event_json(
        io : IO,
        batch : Columnar::RecordBatch,
        r : Int32,
      ) : Nil
        op_tag = if ops = batch.ops
                   ChangelogOp.from_value(ops.raw_value(r)).tag
                 else
                   ChangelogOp::Insert.tag
                 end

        JSON.build(io) do |json|
          json.object do
            json.field "op", op_tag
            json.field "row" do
              write_row_object(json, batch, r)
            end
          end
        end
      end

      private def each_logical_row(batch : Columnar::RecordBatch, & : Int32 ->) : Nil
        if sel = batch.selection
          sel_ptr = sel.indices_ptr
          sel.length.times do |k|
            yield sel_ptr[k].to_i32
          end
        else
          batch.physical_row_count.times do |r|
            yield r
          end
        end
      end

      private def write_row_object(
        json : JSON::Builder,
        batch : Columnar::RecordBatch,
        r : Int32,
      ) : Nil
        json.object do
          batch.schema.fields.each_with_index do |field, c_idx|
            json.field(field.name) do
              write_column_value(json, batch[c_idx], r)
            end
          end
        end
      end

      private def write_column_value(
        json : JSON::Builder,
        col : Columnar::ColumnArray,
        r : Int32,
      ) : Nil
        if col.null?(r)
          json.null
          return
        end

        case col
        when Columnar::Int8Array   then json.number(col.raw_value(r))
        when Columnar::Int16Array  then json.number(col.raw_value(r))
        when Columnar::Int32Array  then json.number(col.raw_value(r))
        when Columnar::Int64Array  then json.number(col.raw_value(r))
        when Columnar::UInt8Array  then json.number(col.raw_value(r))
        when Columnar::UInt16Array then json.number(col.raw_value(r))
        when Columnar::UInt32Array then json.number(col.raw_value(r))
        when Columnar::UInt64Array then json.number(col.raw_value(r))
        when Columnar::Float32Array
          v = col.raw_value(r)
          v.finite? ? json.number(v) : json.null
        when Columnar::Float64Array
          v = col.raw_value(r)
          v.finite? ? json.number(v) : json.null
        when Columnar::BooleanArray
          json.bool(col.raw_value(r))
        when Columnar::Utf8ViewArray
          json.string(String.new(col.raw_bytes(r)))
        when Columnar::ConstantArray
          write_column_value(json, col.value, 0)
        when Columnar::ListArray
          s, e = col.value_range(r)
          json.array do
            (s...e).each do |idx|
              write_column_value(json, col.values, idx)
            end
          end
        when Columnar::StructArray
          json.object do
            col.field_names.each_with_index do |fname, i|
              json.field(fname) do
                write_column_value(json, col.children[i], r)
              end
            end
          end
        when Columnar::DictionaryArray
          write_column_value(json, col.values, col.key_at(r))
        else
          raise UnsupportedError.new("HttpApi cannot serialize column type #{col.class}")
        end
      end
    end
  end
end

module Arrow
  # Uniform columnar file-format interfaces (`Format`, `Metadata`, `ReadOptions`,
  # `Registry`, and `LimitedBatchStream`) shared by Parquet, Avro, ORC, Vortex,
  # and Arrow IPC readers/writers.
  module File
    # Uniform columnar file format interface implemented by Parquet, Avro, ORC,
    # Vortex, and IPC readers/writers.
    #
    # ```
    # registry = Arrow::File::Registry.new
    # # After registering a concrete Format implementation:
    # if fmt = registry.for_path?("s3://bucket/orders.parquet")
    #   opts = Arrow::File::ReadOptions.new(limit: 100_i64)
    #   batches = ::File.open("orders.parquet", "rb") { |io| fmt.read_all(io, opts) }
    #   batches.each(&.release)
    # end
    # ```
    module Format
      # Canonical lowercase format identifier (e.g. `"parquet"`, `"vortex"`, `"orc"`).
      abstract def name : String
      # File extensions associated with this format (e.g. `["parquet", "pq"]`).
      abstract def file_extensions : Array(String)
      # Parses file footer/header metadata without decoding row payloads.
      abstract def read_metadata(io : IO) : Metadata
      # Opens a streaming `Arrow::BatchStream` reading from `io` with `options`.
      abstract def open_stream(io : IO, options : ReadOptions) : Arrow::BatchStream

      # Opens a streaming `Arrow::BatchStream` using default `ReadOptions`.
      def open_stream(io : IO) : Arrow::BatchStream
        open_stream(io, ReadOptions.new)
      end

      # Reads and collects all batches from `io` using `options`.
      # Caller owns the returned batches and must `#release` each one.
      def read_all(io : IO, options : ReadOptions = ReadOptions.new) : Array(Arrow::RecordBatch)
        stream = open_stream(io, options)
        begin
          stream.collect_batches
        ensure
          stream.close
        end
      end

      # Scoped block form of `#read_all`: reads all batches from `io`, yields them to
      # the block, and deterministically releases every batch in an `ensure` block.
      def read_all(io : IO, options : ReadOptions = ReadOptions.new, & : Array(Arrow::RecordBatch) -> U) : U forall U
        batches = read_all(io, options)
        begin
          yield batches
        ensure
          batches.each(&.release)
        end
      end

      # Opens a scoped `Arrow::BatchCursor` (`Iterator(Arrow::LeasedBatch)`) over `io`.
      # Each batch is automatically released back to its `MemoryPool` before the next
      # batch is pulled, and the stream is always closed when the block exits.
      def with_batches(io : IO, options : ReadOptions = ReadOptions.new, & : Arrow::BatchCursor -> U) : U forall U
        open_stream(io, options).with_batches do |cursor|
          yield cursor
        end
      end

      # Lazily streams batches from `io` as scoped `Arrow::LeasedBatch`es, releasing
      # each batch back to its `MemoryPool` before pulling the next and closing the
      # stream on exit (normal, `break`, or exception).
      def each_batch(io : IO, options : ReadOptions = ReadOptions.new, & : Arrow::LeasedBatch ->) : Nil
        with_batches(io, options) do |cursor|
          cursor.each { |lease| yield lease }
        end
      end

      # Shared preflight check for `open_stream` implementations:
      # - Records `metrics.record_files_total`
      # - Returns `Arrow::EmptyBatchStream` (with projected schema) if cancelled
      #   or if `limit <= 0`
      # - Records `metrics.record_files_pruned` and returns `Arrow::EmptyBatchStream`
      #   if any predicate is `AlwaysFalse`
      # - Otherwise returns `nil` so the caller proceeds to open the file and call
      #   `metrics.try(&.record_files_read)`.
      def preflight_stream(schema : Arrow::Schema, options : ReadOptions) : Arrow::BatchStream?
        options.metrics.try(&.record_files_total)
        projected_schema = if proj = options.projection
                             schema.project(proj)
                           else
                             schema
                           end

        if options.cancellation.try(&.cancelled?)
          return Arrow::EmptyBatchStream.new(projected_schema)
        end

        if (lim = options.limit) && lim <= 0_i64
          return Arrow::EmptyBatchStream.new(projected_schema)
        end

        if options.predicates.any?(&.kind.always_false?)
          options.metrics.try(&.record_files_pruned)
          return Arrow::EmptyBatchStream.new(projected_schema)
        end

        nil
      end

      # Serializes `batches` conforming to `schema` into `io`.
      abstract def write_batches(io : IO, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil

      # Drains `stream`, writes all batches to `io`, deterministically releases
      # every batch back to its `MemoryPool`, and returns the total row count written.
      def write_stream(io : IO, stream : Arrow::BatchStream) : Int64
        batches = stream.collect_batches
        total_rows = 0_i64
        begin
          batches.each { |b| total_rows += b.row_count.to_i64 }
          write_batches(io, stream.schema, batches)
          total_rows
        ensure
          batches.each(&.release)
        end
      end
    end
  end
end

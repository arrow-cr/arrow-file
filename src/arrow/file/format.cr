module Arrow
  module File
    # Uniform columnar file format interface implemented by Parquet, Avro, ORC,
    # Vortex, and IPC readers/writers.
    module Format
      abstract def name : String
      abstract def file_extensions : Array(String)
      abstract def read_metadata(io : IO) : Metadata
      abstract def open_stream(io : IO, options : ReadOptions) : Arrow::BatchStream

      def open_stream(io : IO) : Arrow::BatchStream
        open_stream(io, ReadOptions.new)
      end

      def read_all(io : IO, options : ReadOptions = ReadOptions.new) : Array(Arrow::RecordBatch)
        stream = open_stream(io, options)
        begin
          stream.collect_batches
        ensure
          stream.close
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

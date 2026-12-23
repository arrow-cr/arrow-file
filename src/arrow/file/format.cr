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
        open_stream(io, options).collect_batches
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

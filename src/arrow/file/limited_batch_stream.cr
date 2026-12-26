require "sync"

module Arrow
  module File
    # Pull-based `Arrow::BatchStream` decorator that enforces cooperative
    # cancellation, exact row limits (via zero-copy `RecordBatch#slice`),
    # optional `Arrow::Stats::ReadMetrics` row accounting, and guaranteed
    # `#close` forwarding to the inner stream.
    #
    # Threads may share one stream, and the row limit holds across them, if they may
    # share the inner stream.
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
    # batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)] of Arrow::ColumnArray)
    # stream = Arrow::File::LimitedBatchStream.new(Arrow::SingleBatchStream.new(schema, batch), limit: 2_i64)
    # stream.with_batches { |c| c.sum(&.row_count) } # => 2
    # ```
    class LimitedBatchStream
      include Arrow::BatchStream

      @inner : Arrow::BatchStream
      @limit : Int64?
      @cancellation : Arrow::CancellationToken?
      @metrics : Arrow::Stats::ReadMetrics?
      # Guards the three below. Never held while calling the inner stream, so `#close`
      # can interrupt a pull that is waiting for data.
      @lock = Sync::Mutex.new
      @emitted : Int64 = 0_i64
      # Set at the end of the data, when others may still hold a batch they have pulled.
      @finished : Bool = false
      @closed : Bool = false

      # Wraps `inner` with an optional row `limit`, cooperative `cancellation`
      # token, and `metrics` sink.
      def initialize(
        @inner : Arrow::BatchStream,
        @limit : Int64? = nil,
        @cancellation : Arrow::CancellationToken? = nil,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
      )
      end

      def schema : Arrow::Schema
        @inner.schema
      end

      def next_batch : Arrow::RecordBatch?
        return close if @cancellation.try(&.cancelled?)
        return finish unless open?
        batch = @inner.next_batch || return finish

        if @cancellation.try(&.cancelled?)
          batch.release
          return close
        end
        unless rows = claim(batch.row_count)
          batch.release
          return finish
        end

        if rows < batch.row_count
          whole = batch
          begin
            batch = whole.slice(0, rows)
          ensure
            whole.release
          end
        end
        @metrics.try(&.record_rows_read(rows))
        batch
      end

      # Whether more rows may be emitted.
      private def open? : Bool
        @lock.synchronize { !@closed && !@finished && ((limit = @limit) ? @emitted < limit : true) }
      end

      # Reserves up to `rows` rows of the limit, or returns `nil` when none is left.
      private def claim(rows : Int32) : Int32?
        @lock.synchronize do
          return nil if @closed
          if limit = @limit
            left = limit - @emitted
            return nil if left <= 0
            rows = left.to_i32 if left < rows
          end
          @emitted += rows
          rows
        end
      end

      # Closes the inner stream after its last batch. Unlike `#close`, it leaves batches
      # that other callers have pulled and not yet claimed to them.
      private def finish : Nil
        @lock.synchronize do
          return if @closed || @finished
          @finished = true
        end
        @inner.close
      end

      def close : Nil
        @lock.synchronize do
          return if @closed
          @closed = true
          return if @finished
        end
        @inner.close
      end
    end
  end
end

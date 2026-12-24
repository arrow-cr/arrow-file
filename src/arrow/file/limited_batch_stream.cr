module Arrow
  module File
    # Pull-based `Arrow::BatchStream` decorator that enforces cooperative
    # cancellation, exact row limits (via zero-copy `RecordBatch#slice`),
    # optional `Arrow::Stats::ReadMetrics` row accounting, and guaranteed
    # `#close` forwarding to the inner stream.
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
      @emitted : Int64 = 0_i64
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
        return nil if @closed

        if (cancel = @cancellation) && cancel.cancelled?
          close
          return nil
        end

        if (lim = @limit) && @emitted >= lim
          close
          return nil
        end

        batch = @inner.next_batch
        unless batch
          close
          return nil
        end

        if (cancel = @cancellation) && cancel.cancelled?
          batch.release
          close
          return nil
        end

        if lim = @limit
          rem = lim - @emitted
          if rem <= 0_i64
            batch.release
            close
            return nil
          end
          if batch.row_count.to_i64 > rem
            sliced = begin
              batch.slice(0, rem.to_i32)
            ensure
              batch.release
            end
            batch = sliced
          end
        end

        @emitted += batch.row_count.to_i64
        @metrics.try(&.record_rows_read(batch.row_count))
        batch
      end

      def close : Nil
        return if @closed
        @closed = true
        @inner.close
      end
    end
  end
end

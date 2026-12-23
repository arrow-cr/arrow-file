module Arrow
  # Zero-allocation `Arrow::BatchStream` that immediately yields `nil` while
  # preserving its declared `Arrow::Schema`.
  class EmptyBatchStream
    include BatchStream

    getter schema : Schema

    def initialize(@schema : Schema)
    end

    def next_batch : RecordBatch?
      nil
    end

    def close : Nil
    end
  end
end

module Arrow
  # Zero-allocation `Arrow::BatchStream` that immediately yields `nil` while
  # preserving its declared `Arrow::Schema`.
  #
  # ```
  # schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
  # stream = Arrow::EmptyBatchStream.new(schema)
  # stream.next_batch # => nil
  # ```
  class EmptyBatchStream
    include BatchStream

    getter schema : Schema

    # Creates an empty stream advertising `schema`.
    def initialize(@schema : Schema)
    end

    def next_batch : RecordBatch?
      nil
    end

    def close : Nil
    end
  end
end

module Arrow
  module File
    # Uniform read/scan options passed to `Arrow::File::Format#open_stream` and `#read_all`.
    struct ReadOptions
      getter projection : Array(Int32)?
      getter predicates : Array(Arrow::Predicate)
      getter limit : Int64?
      getter pool : Arrow::MemoryPool
      getter cancellation : Arrow::CancellationToken?
      getter metrics : Arrow::Stats::ReadMetrics?

      def initialize(
        @projection : Array(Int32)? = nil,
        @predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        @limit : Int64? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @cancellation : Arrow::CancellationToken? = nil,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
      )
      end
    end
  end
end

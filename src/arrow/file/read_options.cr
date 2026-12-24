module Arrow
  module File
    # Uniform read/scan options passed to `Arrow::File::Format#open_stream` and `#read_all`.
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # metrics = Arrow::Stats::ReadMetrics.new
    # opts = Arrow::File::ReadOptions.new(
    #   projection: [0, 2],
    #   predicates: [Arrow::Predicate.gt("id", 10_i64)],
    #   limit: 1000_i64,
    #   pool: pool,
    #   metrics: metrics,
    # )
    # ```
    struct ReadOptions
      # Optional zero-based column indices to read (nil reads all columns).
      getter projection : Array(Int32)?
      # Pushdown predicates evaluated for row-group/stripe pruning and filtering.
      getter predicates : Array(Arrow::Predicate)
      # Optional maximum number of rows to emit across the scan.
      getter limit : Int64?
      # `Arrow::MemoryPool` used for allocating decoded output arrays.
      getter pool : Arrow::MemoryPool
      # Optional cooperative cancellation token checked during streaming.
      getter cancellation : Arrow::CancellationToken?
      # Optional atomic telemetry sink recording files/chunks pruned and rows read.
      getter metrics : Arrow::Stats::ReadMetrics?

      # Creates a new `ReadOptions` configuring optional `projection`, `predicates`,
      # `limit`, `pool`, `cancellation`, and `metrics`.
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

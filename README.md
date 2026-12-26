# arrow-file

Uniform zero-overhead columnar file format interfaces (`Arrow::File::Format`, `Arrow::File::Metadata`, `Arrow::File::ReadOptions`, `Arrow::File::Registry`), streaming decorators (`Arrow::File::LimitedBatchStream`, `Arrow::EmptyBatchStream`), and random-access IO utilities (`Arrow::File::IOUtils`) for Crystal Arrow file formats.

## Features

- **Uniform Format Interface (`Arrow::File::Format`):** Common contract implemented by Arrow file format codecs (Parquet, Avro, ORC, Vortex, IPC) with `name`, `file_extensions`, `read_metadata`, `open_stream`, `read_all`, `write_batches`, `write_stream`, and shared `preflight_stream` short-circuiting for cancellation, zero limits, and `AlwaysFalse` predicates.
- **File Metadata & Read Options (`Arrow::File::Metadata`, `Arrow::File::ReadOptions`):** Exposes `schema`, `row_count`, and `row_group_count` alongside uniform scan configuration (`projection`, `predicates`, `limit`, `pool`, `cancellation`, `metrics`).
- **Thread-Safe Format Registry (`Arrow::File::Registry`):** Maps canonical format names and file extensions / object-store URIs (stripping query strings & fragments) to registered `Arrow::File::Format` implementations (`register`, `for_name?`, `for_path?`, `names`).
- **Stream Utilities (`Arrow::File::LimitedBatchStream`, `Arrow::EmptyBatchStream`):** Pull-based stream decorator enforcing cooperative cancellation, exact row limits via zero-copy `RecordBatch#slice`, and `ReadMetrics` row accounting, plus a zero-allocation `EmptyBatchStream`.
- **Zero-Copy IO Helpers (`Arrow::File::IOUtils`):** O(1) `io_size`, `read_tail`, and `read_range` with zero-copy sub-slicing on `IO::Memory` and buffer reuse on generic seekable `IO`s.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-file:
    github: arrow-cr/arrow-file
    version: ~> 1.0.0
```

## Quick Example

```crystal
require "arrow-file"

pool = Arrow::MemoryPool.new
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
])

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64], pool: pool),
] of Arrow::ColumnArray)

metrics = Arrow::Stats::ReadMetrics.new
inner = Arrow::SingleBatchStream.new(schema, batch)
limited = Arrow::File::LimitedBatchStream.new(inner, limit: 3_i64, metrics: metrics)

limited.with_batches do |cursor|
  cursor.each do |lease|
    puts "Emitted #{lease.row_count} rows"
  end
end
puts "Metrics rows_read=#{metrics.rows_read}"

# Zero-copy tail & range reads on IO::Memory
io = IO::Memory.new("HEADER...PAYLOAD...FOOTER")
tail, offset, total = Arrow::File::IOUtils.read_tail(io, 6)
puts "Tail=#{String.new(tail)} at #{offset}/#{total}"

pool.trim_cache
```

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT

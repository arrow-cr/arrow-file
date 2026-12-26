require "./spec_helper"

private struct DummyMetadata
  include Arrow::File::Metadata

  getter schema : Arrow::Schema
  getter row_count : Int64

  def initialize(@schema : Arrow::Schema, @row_count : Int64)
  end
end

private class InMemoryInt64Format
  include Arrow::File::Format

  getter name : String
  getter file_extensions : Array(String)

  def initialize(@name : String = "dummy", @file_extensions : Array(String) = [".dmy", "dummy"])
  end

  def read_metadata(io : IO) : Arrow::File::Metadata
    io.rewind if io.responds_to?(:rewind)
    count = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
    schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
    DummyMetadata.new(schema, count)
  end

  def open_stream(io : IO, options : Arrow::File::ReadOptions = Arrow::File::ReadOptions.new) : Arrow::BatchStream
    io.rewind if io.responds_to?(:rewind)
    count = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
    schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])

    if lim = options.limit
      count = Math.min(count, lim)
    end
    return Arrow::EmptyBatchStream.new(schema) if count <= 0

    options.cancellation.try(&.check!)
    vals = Array(Int64).new(count.to_i32) do
      io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
    end
    arr = Arrow::Int64Array.from_values(vals, pool: options.pool)
    batch = Arrow::RecordBatch.new(schema, [arr] of Arrow::ColumnArray)
    options.metrics.try do |m|
      m.record_file_read
      m.record_row_group_read
      m.record_rows_read(vals.size)
      m.record_bytes_read((vals.size + 1) * 8)
    end
    Arrow::SingleBatchStream.new(schema, batch)
  end

  def write_batches(io : IO, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
    total = 0_i64
    batches.each { |b| total += b.row_count.to_i64 }
    io.write_bytes(total, IO::ByteFormat::LittleEndian)
    batches.each do |batch|
      col = batch[0].as(Arrow::Int64Array)
      batch.row_count.times do |i|
        idx = batch.selection ? batch.selection.not_nil![i].to_i32 : i
        io.write_bytes(col.values_ptr[idx], IO::ByteFormat::LittleEndian)
      end
    end
  end
end

private class FailingWriteFormat < InMemoryInt64Format
  def write_batches(io : IO, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
    raise IO::Error.new("disk full")
  end
end

private class FailingCollectStream
  include Arrow::BatchStream

  getter schema : Arrow::Schema
  getter? closed : Bool = false
  getter close_count : Int32 = 0

  @scratch : Arrow::AlignedBuffer?

  def initialize(@schema : Arrow::Schema, pool : Arrow::MemoryPool)
    @scratch = Arrow::AlignedBuffer.allocate(256, pool: pool)
  end

  def next_batch : Arrow::RecordBatch?
    raise IO::Error.new("stream read failed")
  end

  # Deliberately override collect_batches WITHOUT ensure close to verify
  # Format#read_all still closes the stream on exception.
  def collect_batches : Array(Arrow::RecordBatch)
    next_batch
    [] of Arrow::RecordBatch
  end

  def close : Nil
    @close_count += 1
    return if @closed
    @closed = true
    if s = @scratch
      @scratch = nil
      s.release
    end
  end
end

private class FailingStreamFormat < InMemoryInt64Format
  getter last_stream : FailingCollectStream? = nil

  def open_stream(io : IO, options : Arrow::File::ReadOptions = Arrow::File::ReadOptions.new) : Arrow::BatchStream
    schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
    s = FailingCollectStream.new(schema, options.pool)
    @last_stream = s
    s
  end
end

private class TrackingBatchStream
  include Arrow::BatchStream

  getter schema : Arrow::Schema
  getter? closed : Bool = false
  getter close_count : Int32 = 0
  getter pulls : Int32 = 0

  @batches : Array(Arrow::RecordBatch)
  @idx : Int32 = 0
  @on_pull : Proc(Int32, Nil)?

  def initialize(@schema : Arrow::Schema, @batches : Array(Arrow::RecordBatch), @on_pull : Proc(Int32, Nil)? = nil)
  end

  def next_batch : Arrow::RecordBatch?
    return nil if @closed
    @pulls += 1
    @on_pull.try(&.call(@pulls))
    return nil if @idx >= @batches.size
    batch = @batches[@idx]
    @idx += 1
    batch
  end

  def close : Nil
    @close_count += 1
    return if @closed
    @closed = true
    while @idx < @batches.size
      @batches[@idx].release
      @idx += 1
    end
  end
end

# Makes batches of 7 rows forever, letting other fibers run meanwhile.
# Has one batch, which arrives only when told to.
private class SlowBatchStream
  include Arrow::BatchStream

  getter schema : Arrow::Schema
  getter pulled = Channel(Nil).new
  getter deliver = Channel(Nil).new
  getter closed = 0

  def initialize(@schema, @pool : Arrow::MemoryPool)
    @started = false
  end

  def next_batch : Arrow::RecordBatch?
    return nil if @started
    @started = true
    @pulled.send(nil)
    @deliver.receive
    Arrow::RecordBatch.new(@schema, [Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: @pool)] of Arrow::ColumnArray)
  end

  def close : Nil
    @closed += 1
  end
end

private class EndlessStream
  include Arrow::BatchStream

  getter schema : Arrow::Schema

  def initialize(@schema : Arrow::Schema, @pool : Arrow::MemoryPool)
  end

  def next_batch : Arrow::RecordBatch?
    Fiber.yield
    Arrow::RecordBatch.new(@schema, [Arrow::Int64Array.from_values(Array.new(7, 1_i64), pool: @pool)] of Arrow::ColumnArray)
  end

  def close : Nil
  end
end

private class GenericSeekableIO < IO
  def initialize(@inner : IO::Memory)
  end

  def read(slice : Bytes) : Int32
    @inner.read(slice)
  end

  def write(slice : Bytes) : Nil
    @inner.write(slice)
  end

  def pos : Int64
    @inner.pos.to_i64
  end

  def seek(offset : Int, whence : IO::Seek = IO::Seek::Set) : Nil
    @inner.seek(offset, whence)
  end
end

describe Arrow::EmptyBatchStream do
  it "yields nil immediately while preserving schema" do
    schema = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.int32)])
    stream = Arrow::EmptyBatchStream.new(schema)
    stream.schema.should eq(schema)
    stream.next_batch.should be_nil
    stream.collect_batches.should be_empty
    stream.close
  end
end

describe Arrow::File::Format do
  it "supports metadata, write_stream, open_stream, and read_all with zero pool leaks" do
    with_checked_pool do |pool|
      fmt = InMemoryInt64Format.new
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      b1 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool)] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([30_i64], pool: pool)] of Arrow::ColumnArray)
      in_stream = Arrow::ArrayBatchStream.new(schema, [b1, b2])

      io = IO::Memory.new
      written = fmt.write_stream(io, in_stream)
      written.should eq(3_i64)
      # write_stream must have released all input batches
      pool.used_bytes.should eq(0_i64)

      meta = fmt.read_metadata(io)
      meta.schema.should eq(schema)
      meta.row_count.should eq(3_i64)
      meta.row_group_count.should eq(1)

      metrics = Arrow::Stats::ReadMetrics.new
      opts = Arrow::File::ReadOptions.new(
        projection: [0],
        predicates: [Arrow::Predicate.gte("id", 10_i64)],
        limit: 2_i64,
        pool: pool,
        metrics: metrics,
      )
      batches = fmt.read_all(io, opts)
      begin
        batches.size.should eq(1)
        batches[0][0].as(Arrow::Int64Array).to_a.should eq([10_i64, 20_i64])
        metrics.files_read.should eq(1_i64)
        metrics.row_groups_read.should eq(1_i64)
        metrics.rows_read.should eq(2_i64)
        metrics.bytes_read.should eq(24_i64)
      ensure
        batches.each(&.release)
      end
    end
  end

  it "respects CancellationToken via ReadOptions" do
    with_checked_pool do |pool|
      fmt = InMemoryInt64Format.new
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray)
      io = IO::Memory.new
      fmt.write_stream(io, Arrow::SingleBatchStream.new(schema, batch))

      token = Arrow::CancellationToken.new
      token.cancel("stop")
      opts = Arrow::File::ReadOptions.new(pool: pool, cancellation: token)
      expect_raises(Arrow::CancelledError) do
        fmt.open_stream(io, opts)
      end
    end
  end

  it "releases stream batches even when write_batches raises and supports default ReadOptions" do
    with_checked_pool do |pool|
      opts = Arrow::File::ReadOptions.new
      opts.projection.should be_nil
      opts.predicates.should be_empty
      opts.limit.should be_nil
      opts.cancellation.should be_nil
      opts.metrics.should be_nil

      failing = FailingWriteFormat.new
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
      expect_raises(IO::Error, "disk full") do
        failing.write_stream(IO::Memory.new, Arrow::SingleBatchStream.new(schema, batch))
      end
    end
  end

  it "guarantees stream.close on exception in read_all without leaking pooled buffers" do
    with_checked_pool do |pool|
      fmt = FailingStreamFormat.new
      opts = Arrow::File::ReadOptions.new(pool: pool)
      expect_raises(IO::Error, "stream read failed") do
        fmt.read_all(IO::Memory.new, opts)
      end
      stream = fmt.last_stream.not_nil!
      stream.closed?.should be_true
      stream.close_count.should eq(1)
    end
  end

  describe "#preflight_stream" do
    it "records metrics, projects schema, and short-circuits cancelled, limit<=0, and always_false" do
      fmt = InMemoryInt64Format.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64),
        Arrow::Field.new("name", Arrow::DataType.utf8_view),
      ])

      # Normal path returns nil and records files_total
      m_ok = Arrow::Stats::ReadMetrics.new
      opts_ok = Arrow::File::ReadOptions.new(projection: [1], metrics: m_ok)
      fmt.preflight_stream(schema, opts_ok).should be_nil
      m_ok.files_total.should eq(1_i64)
      m_ok.files_pruned.should eq(0_i64)

      # Cancelled token returns EmptyBatchStream with projected schema
      m_cancel = Arrow::Stats::ReadMetrics.new
      tok = Arrow::CancellationToken.new
      tok.cancel("done")
      opts_cancel = Arrow::File::ReadOptions.new(projection: [1], cancellation: tok, metrics: m_cancel)
      s_cancel = fmt.preflight_stream(schema, opts_cancel)
      s_cancel.should be_a(Arrow::EmptyBatchStream)
      s_cancel.not_nil!.schema.column_names.should eq(["name"])
      s_cancel.not_nil!.next_batch.should be_nil
      m_cancel.files_total.should eq(1_i64)
      m_cancel.files_pruned.should eq(0_i64)

      # limit <= 0 returns EmptyBatchStream with projected schema
      {0_i64, -10_i64}.each do |lim|
        m_lim = Arrow::Stats::ReadMetrics.new
        opts_lim = Arrow::File::ReadOptions.new(projection: [0], limit: lim, metrics: m_lim)
        s_lim = fmt.preflight_stream(schema, opts_lim)
        s_lim.should be_a(Arrow::EmptyBatchStream)
        s_lim.not_nil!.schema.column_names.should eq(["id"])
        m_lim.files_total.should eq(1_i64)
        m_lim.files_pruned.should eq(0_i64)
      end

      # always_false predicate records files_pruned and returns EmptyBatchStream
      m_prune = Arrow::Stats::ReadMetrics.new
      opts_prune = Arrow::File::ReadOptions.new(
        projection: [1, 0],
        predicates: [Arrow::Predicate.eq("id", 1_i64), Arrow::Predicate.always_false],
        metrics: m_prune,
      )
      s_prune = fmt.preflight_stream(schema, opts_prune)
      s_prune.should be_a(Arrow::EmptyBatchStream)
      s_prune.not_nil!.schema.column_names.should eq(["name", "id"])
      m_prune.files_total.should eq(1_i64)
      m_prune.files_pruned.should eq(1_i64)
    end
  end
end

describe Arrow::File::LimitedBatchStream do
  it "slices batches zero-copy to exact limit, tracks metrics, forwards close, and leaks nothing" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      b1 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([4_i64, 5_i64, 6_i64], pool: pool)] of Arrow::ColumnArray)
      b3 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([7_i64, 8_i64], pool: pool)] of Arrow::ColumnArray)

      inner = TrackingBatchStream.new(schema, [b1, b2, b3])
      metrics = Arrow::Stats::ReadMetrics.new
      stream = Arrow::File::LimitedBatchStream.new(inner, limit: 5_i64, metrics: metrics)

      stream.schema.should eq(schema)
      batches = stream.collect_batches
      begin
        batches.size.should eq(2)
        batches[0][0].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
        batches[1][0].as(Arrow::Int64Array).to_a.should eq([4_i64, 5_i64])
        metrics.rows_read.should eq(5_i64)
        inner.closed?.should be_true
        # Idempotent close forwarding
        stream.close
        inner.close_count.should eq(1)
      ensure
        batches.each(&.release)
      end
    end
  end

  it "short-circuits limit=0 without pulling from inner stream and handles huge limits safely" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      b1 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool)] of Arrow::ColumnArray)
      inner0 = TrackingBatchStream.new(schema, [b1])
      stream0 = Arrow::File::LimitedBatchStream.new(inner0, limit: 0_i64)
      stream0.next_batch.should be_nil
      inner0.pulls.should eq(0)
      inner0.closed?.should be_true

      b2 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool)] of Arrow::ColumnArray)
      inner_big = TrackingBatchStream.new(schema, [b2])
      stream_big = Arrow::File::LimitedBatchStream.new(inner_big, limit: Int64::MAX)
      batches = stream_big.collect_batches
      begin
        batches.size.should eq(1)
        batches[0][0].as(Arrow::Int64Array).to_a.should eq([10_i64, 20_i64])
      ensure
        batches.each(&.release)
      end
    end
  end

  it "stops cooperatively on cancellation before and during pull with zero pool leaks" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      b1 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool)] of Arrow::ColumnArray)
      b3 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([5_i64, 6_i64], pool: pool)] of Arrow::ColumnArray)

      token = Arrow::CancellationToken.new
      # Cancel during pull #2 (simulating cancellation mid-I/O)
      inner = TrackingBatchStream.new(schema, [b1, b2, b3], ->(pull : Int32) {
        token.cancel("stop") if pull == 2
        nil
      })
      metrics = Arrow::Stats::ReadMetrics.new
      stream = Arrow::File::LimitedBatchStream.new(inner, cancellation: token, metrics: metrics)

      batches = stream.collect_batches
      begin
        batches.size.should eq(1)
        batches[0][0].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64])
        metrics.rows_read.should eq(2_i64)
        inner.closed?.should be_true
      ensure
        batches.each(&.release)
      end
    end
  end

  it "holds its limit when several callers pull at once" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      inner = Arrow::File::LimitedBatchStream.new(EndlessStream.new(schema, pool), limit: 1000_i64)
      stream = Arrow::File::LimitedBatchStream.new(inner, limit: 50_i64)
      totals = Channel(Int64).new
      {% if flag?(:execution_context) %}
        context = Fiber::ExecutionContext::Parallel.new("limit", 8)
      {% end %}
      8.times do
        pull = -> do
          rows = 0_i64
          while batch = stream.next_batch
            rows += batch.row_count
            batch.release
          end
          totals.send(rows)
        end
        {% if flag?(:execution_context) %}
          context.spawn { pull.call }
        {% else %}
          spawn { pull.call }
        {% end %}
      end
      Array.new(8) { totals.receive }.sum.should eq(50)
    end
  end

  it "keeps a batch pulled before another caller finds the end" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      inner = SlowBatchStream.new(schema, pool)
      stream = Arrow::File::LimitedBatchStream.new(inner)
      rows = Channel(Int32).new
      spawn do
        batch = stream.next_batch
        rows.send(batch ? batch.row_count : -1)
        batch.try(&.release)
      end
      inner.pulled.receive
      2.times { stream.next_batch.should be_nil }
      inner.closed.should eq(1)
      inner.deliver.send(nil)
      rows.receive.should eq(3)
      stream.close
      inner.closed.should eq(1)

      # `#close` abandons it.
      inner = SlowBatchStream.new(schema, pool)
      stream = Arrow::File::LimitedBatchStream.new(inner)
      spawn { rows.send(stream.next_batch.try(&.row_count) || -1) }
      inner.pulled.receive
      stream.close
      inner.deliver.send(nil)
      rows.receive.should eq(-1)
      inner.closed.should eq(1)
    end
  end
end

describe Arrow::File::IOUtils do
  payload = "0123456789abcdefghijklmnopqrstuvwxyz".to_slice

  it "supports io_size, zero-copy read_tail, and zero-copy read_range on IO::Memory" do
    io = IO::Memory.new(payload, writable: false)
    io.pos = 5

    Arrow::File::IOUtils.io_size(io).should eq(payload.size.to_i64)
    io.pos.should eq(5)

    tail, tail_off, total = Arrow::File::IOUtils.read_tail(io, 10)
    total.should eq(payload.size.to_i64)
    tail_off.should eq((payload.size - 10).to_i64)
    String.new(tail).should eq("qrstuvwxyz")
    # Zero-copy slice points directly into IO::Memory backing buffer
    tail.to_unsafe.should eq(io.to_slice.to_unsafe + tail_off.to_i32)
    io.pos.should eq(5)

    # max_bytes larger than total size returns full buffer
    full_tail, full_off, full_total = Arrow::File::IOUtils.read_tail(io, 1024)
    full_off.should eq(0_i64)
    full_total.should eq(payload.size.to_i64)
    full_tail.should eq(payload)

    # max_bytes == 0 and empty IO
    empty_tail, empty_off, empty_total = Arrow::File::IOUtils.read_tail(io, 0)
    empty_tail.should be_empty
    empty_off.should eq(payload.size.to_i64)
    empty_total.should eq(payload.size.to_i64)

    zero_io = IO::Memory.new
    z_tail, z_off, z_total = Arrow::File::IOUtils.read_tail(zero_io, 16)
    z_tail.should be_empty
    z_off.should eq(0_i64)
    z_total.should eq(0_i64)

    # Zero-copy read_range
    rng = Arrow::File::IOUtils.read_range(io, 10_i64, 6)
    String.new(rng).should eq("abcdef")
    rng.to_unsafe.should eq(io.to_slice.to_unsafe + 10)
    Arrow::File::IOUtils.read_range(io, 10_i64, 0).should be_empty

    expect_raises(IO::EOFError) { Arrow::File::IOUtils.read_range(io, 32_i64, 10) }
    expect_raises(ArgumentError) { Arrow::File::IOUtils.read_range(io, -1_i64, 4) }
    expect_raises(ArgumentError) { Arrow::File::IOUtils.read_range(io, 0_i64, -1) }
    expect_raises(ArgumentError) { Arrow::File::IOUtils.read_tail(io, -1) }
  end

  it "reports a range that ends past Int64::MAX as end of file" do
    io = IO::Memory.new("PAR1".to_slice)
    expect_raises(IO::EOFError) { Arrow::File::IOUtils.read_range(io, Int64::MAX, 8) }
    expect_raises(IO::EOFError) { Arrow::File::IOUtils.read_range(io, Int64::MAX - 3, 4) }
  end

  it "supports io_size, read_tail, and read_range (with reusable buffer) on ::File and generic IO" do
    tmp = ::File.tempfile("arrow_file_io_utils") do |f|
      f.write(payload)
    end
    begin
      ::File.open(tmp.path, "rb") do |f|
        f.seek(3, IO::Seek::Set)
        Arrow::File::IOUtils.io_size(f).should eq(payload.size.to_i64)
        f.pos.should eq(3)

        tail, tail_off, total = Arrow::File::IOUtils.read_tail(f, 8)
        total.should eq(payload.size.to_i64)
        tail_off.should eq((payload.size - 8).to_i64)
        String.new(tail).should eq("stuvwxyz")

        # Reusable buffer large enough -> reused in-place
        reusable = Bytes.new(16)
        r1 = Arrow::File::IOUtils.read_range(f, 4_i64, 6, reusable)
        String.new(r1).should eq("456789")
        r1.to_unsafe.should eq(reusable.to_unsafe)

        # Reusable buffer too small -> fresh allocation
        small_buf = Bytes.new(2)
        r2 = Arrow::File::IOUtils.read_range(f, 10_i64, 5, small_buf)
        String.new(r2).should eq("abcde")
        r2.to_unsafe.should_not eq(small_buf.to_unsafe)

        # Out-of-bounds read raises IO::EOFError
        expect_raises(IO::EOFError) { Arrow::File::IOUtils.read_range(f, 34_i64, 10) }
      end
    ensure
      tmp.delete
    end

    # Generic seekable IO fallback restores original pos in io_size
    mem = IO::Memory.new(payload, writable: false)
    mem.pos = 7
    generic = GenericSeekableIO.new(mem)
    Arrow::File::IOUtils.io_size(generic).should eq(payload.size.to_i64)
    generic.pos.should eq(7_i64)

    g_tail, g_off, g_total = Arrow::File::IOUtils.read_tail(generic, 5)
    g_total.should eq(payload.size.to_i64)
    g_off.should eq((payload.size - 5).to_i64)
    String.new(g_tail).should eq("vwxyz")

    g_rng = Arrow::File::IOUtils.read_range(generic, 0_i64, 4)
    String.new(g_rng).should eq("0123")

    # A length from a corrupt file is refused before that much memory is taken.
    before = GC.stats.total_bytes
    expect_raises(IO::EOFError) { Arrow::File::IOUtils.read_range(generic, 4_i64, Int32::MAX) }
    (GC.stats.total_bytes - before).should be < 1_000_000
  end
end

describe Arrow::File::Registry do
  it "registers and resolves formats by name and path extension thread-safely" do
    reg = Arrow::File::Registry.new
    pq = InMemoryInt64Format.new("Parquet", [".parquet", "pq"])
    orc = InMemoryInt64Format.new("orc", ["orc"])
    reg.register(pq).register(orc)

    reg.names.should eq(["orc", "parquet"])
    reg.for_name?("parquet").should eq(pq)
    reg.for_name?("PARQUET").should eq(pq)
    reg.for_name?("ORC").should eq(orc)
    reg.for_name?("missing").should be_nil

    reg.for_path?("/data/part-0000.parquet").should eq(pq)
    reg.for_path?("s3://bucket/table/FILE.PARQUET?versionId=123").should eq(pq)
    reg.for_path?("table/data.pq#frag").should eq(pq)
    reg.for_path?("C:\\data\\stripe.orc").should eq(orc)
    reg.for_path?("/data/noext").should be_nil
    reg.for_path?("/data/.hidden").should be_nil
    reg.for_path?("/dir.v1/noext").should be_nil
    reg.for_path?("/data/trailing.").should be_nil
    reg.for_path?("").should be_nil
    reg.for_path?("/data/part#1.parquet").should eq(pq)
    reg.for_path?("/data/what?.v2#3.orc").should eq(orc)

    # Concurrent read/write safety
    done = Channel(Nil).new(8)
    4.times do |i|
      spawn do
        reg.register(InMemoryInt64Format.new("fmt#{i}", [".f#{i}"]))
        done.send(nil)
      end
    end
    4.times do
      spawn do
        50.times do
          reg.for_path?("a/b.parquet").should eq(pq)
          reg.names
        end
        done.send(nil)
      end
    end
    8.times { done.receive }
  end
end

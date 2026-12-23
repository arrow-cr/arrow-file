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

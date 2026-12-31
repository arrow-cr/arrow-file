require "./spec_helper"

private struct ScopedTestMetadata
  include Arrow::File::Metadata

  getter schema : Arrow::Schema
  getter row_count : Int64

  def initialize(@schema : Arrow::Schema, @row_count : Int64)
  end
end

private class ScopedTestFormat
  include Arrow::File::Format

  getter name : String = "scoped-test"
  getter file_extensions : Array(String) = [".stest"]

  def read_metadata(io : IO) : Arrow::File::Metadata
    schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
    ScopedTestMetadata.new(schema, 4_i64)
  end

  def open_stream(io : IO, options : Arrow::File::ReadOptions = Arrow::File::ReadOptions.new) : Arrow::BatchStream
    schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
    b1 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: options.pool)] of Arrow::ColumnArray)
    b2 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([3_i64, 4_i64], pool: options.pool)] of Arrow::ColumnArray)
    Arrow::ArrayBatchStream.new(schema, [b1, b2])
  end

  def write_batches(io : IO, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
  end
end

describe "Arrow::File::Format scoped reads" do
  it "auto-releases batches in each_batch, with_batches, and block read_all" do
    pool = Arrow::MemoryPool.new
    fmt = ScopedTestFormat.new
    opts = Arrow::File::ReadOptions.new(pool: pool)
    io = IO::Memory.new

    rows = 0
    fmt.each_batch(io, opts) do |lease|
      rows += lease.row_count
    end
    rows.should eq(4)
    pool.used_bytes.should eq(0)

    first_rows = fmt.with_batches(io, opts) do |cursor|
      cursor.first.row_count
    end
    first_rows.should eq(2)
    pool.used_bytes.should eq(0)

    all_rows = fmt.read_all(io, opts) do |batches|
      batches.sum(&.row_count)
    end
    all_rows.should eq(4)
    pool.used_bytes.should eq(0)
  end
end

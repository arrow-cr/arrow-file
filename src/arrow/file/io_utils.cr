module Arrow
  module File
    # Zero-copy-friendly random-access IO helpers shared across columnar file
    # readers (Parquet, ORC, Vortex, IPC, Avro).
    #
    # ```
    # io = IO::Memory.new("PAR1payloadPAR1")
    # Arrow::File::IOUtils.io_size(io) # => 15_i64
    # tail, off, _ = Arrow::File::IOUtils.read_tail(io, 4)
    # String.new(tail)                                          # => "PAR1"
    # String.new(Arrow::File::IOUtils.read_range(io, 4_i64, 7)) # => "payload"
    # ```
    module IOUtils
      extend self

      # Returns the total byte size of `io` without disturbing its current
      # position. Uses O(1) fast paths for `IO::Memory` and `::File`, falling
      # back to seek-to-end and restore for generic seekable `IO`s.
      def io_size(io : IO) : Int64
        case io
        when IO::Memory
          io.bytesize.to_i64
        when ::File
          io.size.to_i64
        else
          saved = io.pos
          begin
            io.seek(0, IO::Seek::End)
            io.pos.to_i64
          ensure
            io.seek(saved, IO::Seek::Set)
          end
        end
      end

      # Reads up to the trailing `max_bytes` of `io`, returning
      # `{tail_bytes, tail_offset, total_size}`.
      #
      # For `IO::Memory`, returns a zero-copy sub-slice into the backing buffer
      # without allocating or altering `io.pos`.
      def read_tail(io : IO, max_bytes : Int32) : {Bytes, Int64, Int64}
        if max_bytes < 0
          raise ArgumentError.new("max_bytes must be non-negative, got #{max_bytes}")
        end

        if io.is_a?(IO::Memory)
          slice = io.to_slice
          total_size = slice.size.to_i64
          tail_len = Math.min(total_size, max_bytes.to_i64).to_i32
          tail_offset = total_size - tail_len.to_i64
          return {Bytes.empty, total_size, total_size} if tail_len == 0
          return {slice[tail_offset.to_i32, tail_len], tail_offset, total_size}
        end

        total_size = io_size(io)
        tail_len = Math.min(total_size, max_bytes.to_i64).to_i32
        tail_offset = total_size - tail_len.to_i64
        return {Bytes.empty, total_size, total_size} if tail_len == 0

        buf = Bytes.new(tail_len)
        io.seek(tail_offset, IO::Seek::Set)
        io.read_fully(buf)
        {buf, tail_offset, total_size}
      end

      # Reads exactly `length` bytes from `io` starting at `offset`.
      #
      # For `IO::Memory`, returns a zero-copy sub-slice into the backing buffer.
      # For generic `IO`s, seeks to `offset` and calls `read_fully`, reusing
      # `buf[0, length]` when `buf` is provided and large enough. Raises `IO::EOFError`, before
      # it allocates much, if `io` ends earlier.
      def read_range(io : IO, offset : Int64, length : Int32, buf : Bytes? = nil) : Bytes
        if offset < 0_i64
          raise ArgumentError.new("offset must be non-negative, got #{offset}")
        end
        if length < 0
          raise ArgumentError.new("length must be non-negative, got #{length}")
        end
        return Bytes.empty if length == 0

        if io.is_a?(IO::Memory)
          slice = io.to_slice
          check_range(offset, length, slice.size.to_i64)
          return slice[offset.to_i32, length]
        end

        # A corrupt length must not allocate far more than there is to read.
        check_range(offset, length, io_size(io)) if length > MAX_UNCHECKED_LENGTH
        target = if b = buf
                   b.size >= length ? b[0, length] : Bytes.new(length)
                 else
                   Bytes.new(length)
                 end
        io.seek(offset, IO::Seek::Set)
        io.read_fully(target)
        target
      end

      private MAX_UNCHECKED_LENGTH = 1 << 20

      private def check_range(offset : Int64, length : Int32, size : Int64) : Nil
        return if offset <= size - length
        raise IO::EOFError.new("Unexpected EOF reading #{length} bytes at offset #{offset} (size #{size})")
      end
    end
  end
end

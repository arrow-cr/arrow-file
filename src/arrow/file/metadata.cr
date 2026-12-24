module Arrow
  module File
    # Uniform metadata interface implemented by columnar file format footers
    # (Parquet, Avro, ORC, Vortex, IPC).
    module Metadata
      # Logical Arrow schema of the file.
      abstract def schema : Arrow::Schema
      # Total number of rows stored in the file.
      abstract def row_count : Int64

      # Number of row groups, stripes, or chunks in the file (defaults to `1`).
      def row_group_count : Int32
        1
      end
    end
  end
end

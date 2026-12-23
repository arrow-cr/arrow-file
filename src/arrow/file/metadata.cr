module Arrow
  module File
    # Uniform metadata interface implemented by columnar file format footers
    # (Parquet, Avro, ORC, Vortex, IPC).
    module Metadata
      abstract def schema : Arrow::Schema
      abstract def row_count : Int64

      def row_group_count : Int32
        1
      end
    end
  end
end

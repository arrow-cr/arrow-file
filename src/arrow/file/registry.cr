module Arrow
  module File
    # Thread-safe registry mapping canonical format names and file extensions
    # to `Arrow::File::Format` implementations.
    #
    # ```
    # registry = Arrow::File::Registry.new
    # registry.names # => [] of String
    # ```
    class Registry
      @lock = Sync::RWLock.new
      @by_name = Hash(String, Format).new
      @by_ext = Hash(String, Format).new

      # Registers `format` under its lowercase `#name` and all normalized `#file_extensions`.
      def register(format : Format) : self
        key = format.name.downcase
        @lock.write do
          @by_name[key] = format
          format.file_extensions.each do |ext|
            norm = normalize_ext(ext)
            @by_ext[norm] = format unless norm.empty?
          end
        end
        self
      end

      # Looks up a registered `Format` by case-insensitive canonical name, or returns `nil`.
      def for_name?(name : String) : Format?
        key = name.downcase
        @lock.read { @by_name[key]? }
      end

      # Looks up a registered `Format` from a file path or URI by inspecting its
      # filename extension, ignoring query strings and URL fragments. If that leaves no known
      # extension, `?` and `#` are taken as parts of the name, as in `part#1.parquet`.
      def for_path?(path : String) : Format?
        extension = extract_ext(without_query(path))
        whole = extract_ext(path)
        @lock.read { @by_ext[extension]? || @by_ext[whole]? }
      end

      # Returns a sorted list of all registered canonical format names.
      def names : Array(String)
        @lock.read { @by_name.keys.sort! }
      end

      private def normalize_ext(ext : String) : String
        trimmed = ext.starts_with?('.') ? ext[1..] : ext
        trimmed.downcase
      end

      # Strips a query string or fragment (e.g. of object-store URIs).
      private def without_query(path : String) : String
        clean = path
        if q = clean.index('?')
          clean = clean[0, q]
        end
        if f = clean.index('#')
          clean = clean[0, f]
        end
        clean
      end

      private def extract_ext(clean : String) : String
        # Inspect only the filename component after the last path separator
        slash = clean.rindex('/')
        bslash = clean.rindex('\\')
        sep = if slash && bslash
                Math.max(slash, bslash)
              else
                slash || bslash
              end
        base = sep ? clean[(sep + 1)..] : clean

        dot = base.rindex('.')
        return "" unless dot && dot > 0 && dot < base.bytesize - 1
        base[(dot + 1)..].downcase
      end
    end
  end
end

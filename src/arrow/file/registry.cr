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
      # filename extension (ignoring query strings and URL fragments).
      def for_path?(path : String) : Format?
        ext = extract_ext(path)
        return nil if ext.empty?
        @lock.read { @by_ext[ext]? }
      end

      # Returns a sorted list of all registered canonical format names.
      def names : Array(String)
        @lock.read { @by_name.keys.sort! }
      end

      private def normalize_ext(ext : String) : String
        trimmed = ext.starts_with?('.') ? ext[1..] : ext
        trimmed.downcase
      end

      private def extract_ext(path : String) : String
        # Strip query string or fragment (e.g. object-store URIs)
        clean = path
        if q = clean.index('?')
          clean = clean[0, q]
        end
        if f = clean.index('#')
          clean = clean[0, f]
        end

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

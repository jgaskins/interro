require "db"
require "pg"
require "file_utils"

module Interro
  # Writes the structure of the database's `public` schema as SQL that
  # recreates it when loaded into an empty database.
  #
  # Definitions come from Postgres's own `pg_get_*def()` functions wherever
  # possible, so that details like index methods, partial index predicates,
  # and constraint options survive the round trip.
  class SchemaGenerator
    @db : DB::Database

    def initialize(@db = CONFIG.write_db)
    end

    def extract_schema(to io : IO) : Nil
      @db.transaction do |transaction|
        db = transaction.connection
        # The pg_get_*def() functions qualify names based on the search_path,
        # so pin it to make the output the same for every connection.
        db.exec "SET LOCAL search_path = public"
        write_schema db, io
      end
    end

    def save_schema(path : String = "db/schema.sql")
      File.open path, "w" do |file|
        extract_schema file
      end
    end

    private def write_schema(db : DB::Connection, io : IO) : Nil
      io << "-- Generated Schema\n"

      functions = query_functions(db)
      # Function bodies may refer to tables that are created further down.
      section io, ["SET check_function_bodies = false;"] unless functions.empty?
      section io, query_extensions(db)
      section io, query_types(db)
      section io, query_sequences(db)
      section io, functions_at_stage(functions, 0), separator: "\n\n"
      section io, table_definitions(db), separator: "\n\n"
      section io, query_sequence_ownership(db)
      section io, query_migrations(db)
      # Functions whose signatures use a table's row type
      section io, functions_at_stage(functions, 1), separator: "\n\n"
      section io, view_definitions(db), separator: "\n\n"
      # Functions whose signatures use a view's row type
      section io, functions_at_stage(functions, 2), separator: "\n\n"
      section io, query_indexes(db)
      # Foreign keys go after indexes because they may reference columns
      # covered only by a unique index.
      section io, query_deferred_constraints(db)
      section io, query_triggers(db)
    end

    private def section(io : IO, statements : Array(String), separator : String = "\n") : Nil
      return if statements.empty?

      io << '\n'
      statements.join io, separator
      io << '\n'
    end

    # SQL condition that excludes objects created by an extension, since
    # `CREATE EXTENSION` creates them.
    private def not_extension_member(catalog : String, oid : String) : String
      "NOT EXISTS (SELECT 1 FROM pg_depend WHERE classid = '#{catalog}'::regclass AND objid = #{oid} AND deptype = 'e')"
    end

    private def query_extensions(db) : Array(String)
      db.query_all <<-SQL, as: String
        SELECT format('CREATE EXTENSION IF NOT EXISTS %I;', extname)
        FROM pg_extension
        WHERE extname <> 'plpgsql'
        ORDER BY extname
      SQL
    end

    # Enums, then domains, ranges, and composite types, since each of these
    # can be built on the ones before it.
    private def query_types(db) : Array(String)
      enums = db.query_all <<-SQL, as: String
        SELECT format(
          'CREATE TYPE %I AS ENUM (%s);',
          t.typname,
          (
            SELECT string_agg(quote_literal(e.enumlabel), ', ' ORDER BY e.enumsortorder)
            FROM pg_enum e
            WHERE e.enumtypid = t.oid
          )
        )
        FROM pg_type t
        WHERE t.typtype = 'e'
          AND t.typnamespace = 'public'::regnamespace
          AND #{not_extension_member "pg_type", "t.oid"}
        ORDER BY t.typname
      SQL

      domains = db.query_all <<-SQL, as: String
        SELECT format('CREATE DOMAIN %I AS %s', t.typname, format_type(t.typbasetype, t.typtypmod))
          || CASE
               WHEN t.typcollation <> base.typcollation THEN ' COLLATE ' || t.typcollation::regcollation::text
               ELSE ''
             END
          || CASE WHEN t.typdefault IS NOT NULL THEN ' DEFAULT ' || t.typdefault ELSE '' END
          || CASE WHEN t.typnotnull THEN ' NOT NULL' ELSE '' END
          || COALESCE((
               SELECT string_agg(format(' CONSTRAINT %I %s', c.conname, pg_get_constraintdef(c.oid)), '' ORDER BY c.conname)
               FROM pg_constraint c
               WHERE c.contypid = t.oid
                 AND c.contype = 'c'
             ), '')
          || ';'
        FROM pg_type t
        JOIN pg_type base ON base.oid = t.typbasetype
        WHERE t.typtype = 'd'
          AND t.typnamespace = 'public'::regnamespace
          AND #{not_extension_member "pg_type", "t.oid"}
        ORDER BY t.typname
      SQL

      ranges = db.query_all <<-SQL, as: String
        SELECT format('CREATE TYPE %I AS RANGE (SUBTYPE = %s', t.typname, format_type(r.rngsubtype, NULL))
          || CASE
               WHEN r.rngsubdiff <> 0 THEN ', SUBTYPE_DIFF = ' || r.rngsubdiff::regproc::text
               ELSE ''
             END
          || ');'
        FROM pg_type t
        JOIN pg_range r ON r.rngtypid = t.oid
        WHERE t.typtype = 'r'
          AND t.typnamespace = 'public'::regnamespace
          AND #{not_extension_member "pg_type", "t.oid"}
        ORDER BY t.typname
      SQL

      composites = db.query_all <<-SQL, as: String
        SELECT format(
          'CREATE TYPE %I AS (%s);',
          t.typname,
          (
            SELECT string_agg(
              quote_ident(a.attname) || ' ' || format_type(a.atttypid, a.atttypmod)
                || CASE
                     WHEN a.attcollation <> attribute_type.typcollation THEN ' COLLATE ' || a.attcollation::regcollation::text
                     ELSE ''
                   END,
              ', '
              ORDER BY a.attnum
            )
            FROM pg_attribute a
            JOIN pg_type attribute_type ON attribute_type.oid = a.atttypid
            WHERE a.attrelid = t.typrelid
              AND a.attnum > 0
              AND NOT a.attisdropped
          )
        )
        FROM pg_type t
        JOIN pg_class c ON c.oid = t.typrelid
        WHERE t.typtype = 'c'
          AND c.relkind = 'c'
          AND t.typnamespace = 'public'::regnamespace
          AND #{not_extension_member "pg_type", "t.oid"}
        ORDER BY t.typname
      SQL

      enums + domains + ranges + composites
    end

    # Sequences that columns use, such as the ones behind `serial` columns.
    # Identity columns create their own sequences, so those are left out.
    private def query_sequences(db) : Array(String)
      db.query_all <<-SQL, as: String
        SELECT format(
          'CREATE SEQUENCE IF NOT EXISTS %I AS %s INCREMENT BY %s MINVALUE %s MAXVALUE %s START WITH %s CACHE %s%s;',
          c.relname,
          format_type(s.seqtypid, NULL),
          s.seqincrement,
          s.seqmin,
          s.seqmax,
          s.seqstart,
          s.seqcache,
          CASE WHEN s.seqcycle THEN ' CYCLE' ELSE '' END
        )
        FROM pg_sequence s
        JOIN pg_class c ON c.oid = s.seqrelid
        WHERE c.relnamespace = 'public'::regnamespace
          AND NOT EXISTS (
            SELECT 1
            FROM pg_depend
            WHERE classid = 'pg_class'::regclass
              AND objid = c.oid
              AND deptype IN ('e', 'i')
          )
        ORDER BY c.relname
      SQL
    end

    private def query_sequence_ownership(db) : Array(String)
      db.query_all <<-SQL, as: String
        SELECT format('ALTER SEQUENCE %I OWNED BY %I.%I;', s.relname, t.relname, a.attname)
        FROM pg_class s
        JOIN pg_depend d
          ON d.classid = 'pg_class'::regclass
          AND d.objid = s.oid
          AND d.refclassid = 'pg_class'::regclass
          AND d.refobjsubid > 0
          AND d.deptype = 'a'
        JOIN pg_class t ON t.oid = d.refobjid
        JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid
        WHERE s.relkind = 'S'
          AND s.relnamespace = 'public'::regnamespace
          AND t.relnamespace = 'public'::regnamespace
        ORDER BY s.relname
      SQL
    end

    private def query_functions(db) : Array(Function)
      db.query_all <<-SQL, as: Function
        SELECT
          rtrim(pg_get_functiondef(p.oid), E' \\n') || ';' AS definition,
          -- 0: depends on no tables or views, so it can go before the tables
          -- 1: depends on a table, such as by returning its row type
          -- 2: depends on a view
          COALESCE((
            SELECT max(CASE WHEN rel.relkind IN ('v', 'm') THEN 2 ELSE 1 END)
            FROM pg_depend d
            LEFT JOIN pg_type typ
              ON d.refclassid = 'pg_type'::regclass
              AND typ.oid = d.refobjid
            LEFT JOIN pg_type element_type ON element_type.oid = typ.typelem
            JOIN pg_class rel ON rel.oid = CASE
              WHEN d.refclassid = 'pg_class'::regclass THEN d.refobjid
              ELSE COALESCE(NULLIF(typ.typrelid, 0), element_type.typrelid)
            END
            WHERE d.classid = 'pg_proc'::regclass
              AND d.objid = p.oid
              AND rel.relkind IN ('r', 'p', 'v', 'm', 'f')
          ), 0) AS stage
        FROM pg_proc p
        WHERE p.pronamespace = 'public'::regnamespace
          AND p.prokind IN ('f', 'p')
          AND #{not_extension_member "pg_proc", "p.oid"}
        ORDER BY p.proname, pg_get_function_identity_arguments(p.oid)
      SQL
    end

    struct Function
      include DB::Serializable

      getter definition : String
      getter stage : Int32
    end

    private def functions_at_stage(functions : Array(Function), stage : Int32) : Array(String)
      functions.select { |function| function.stage == stage }.map(&.definition)
    end

    private def table_definitions(db) : Array(String)
      tables = db.query_all <<-SQL, as: Table
        SELECT
          quote_ident(c.relname) AS name,
          c.relpersistence = 'u' AS unlogged,
          quote_ident(parent.relname) AS parent,
          CASE WHEN c.relispartition THEN pg_get_expr(c.relpartbound, c.oid) END AS partition_bound,
          CASE WHEN c.relkind = 'p' THEN pg_get_partkeydef(c.oid) END AS partition_key,
          array_to_string(c.reloptions, ', ') AS options
        FROM pg_class c
        LEFT JOIN pg_inherits inheritance
          ON c.relispartition
          AND inheritance.inhrelid = c.oid
        LEFT JOIN pg_class parent ON parent.oid = inheritance.inhparent
        WHERE c.relnamespace = 'public'::regnamespace
          AND c.relkind IN ('r', 'p')
          AND #{not_extension_member "pg_class", "c.oid"}
        ORDER BY c.relname
      SQL

      columns = db.query_all(<<-SQL, as: {String, String}).group_by(&.first)
        SELECT
          quote_ident(c.relname),
          quote_ident(a.attname) || ' ' || format_type(a.atttypid, a.atttypmod)
            || CASE
                 WHEN a.attcollation <> typ.typcollation THEN ' COLLATE ' || a.attcollation::regcollation::text
                 ELSE ''
               END
            || CASE a.attidentity
                 WHEN 'a' THEN ' GENERATED ALWAYS AS IDENTITY'
                 WHEN 'd' THEN ' GENERATED BY DEFAULT AS IDENTITY'
                 ELSE ''
               END
            || CASE a.attgenerated
                 WHEN 's' THEN ' GENERATED ALWAYS AS (' || pg_get_expr(def.adbin, def.adrelid) || ') STORED'
                 WHEN 'v' THEN ' GENERATED ALWAYS AS (' || pg_get_expr(def.adbin, def.adrelid) || ') VIRTUAL'
                 ELSE ''
               END
            || CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END
            || CASE
                 WHEN a.attgenerated NOT IN ('s', 'v') AND def.adbin IS NOT NULL
                   THEN ' DEFAULT ' || pg_get_expr(def.adbin, def.adrelid)
                 ELSE ''
               END
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_type typ ON typ.oid = a.atttypid
        LEFT JOIN pg_attrdef def
          ON def.adrelid = a.attrelid
          AND def.adnum = a.attnum
        WHERE c.relnamespace = 'public'::regnamespace
          AND c.relkind IN ('r', 'p')
          AND NOT c.relispartition
          AND a.attnum > 0
          AND NOT a.attisdropped
        ORDER BY c.relname, a.attnum
      SQL

      # Validated primary key, unique, check, and exclusion constraints go
      # inside CREATE TABLE. Constraints that a partition inherits from its
      # parent are left out, since attaching the partition creates them.
      constraints = db.query_all(<<-SQL, as: {String, String}).group_by(&.first)
        SELECT
          quote_ident(c.relname),
          format('CONSTRAINT %I %s', con.conname, pg_get_constraintdef(con.oid))
        FROM pg_constraint con
        JOIN pg_class c ON c.oid = con.conrelid
        WHERE c.relnamespace = 'public'::regnamespace
          AND c.relkind IN ('r', 'p')
          AND con.contype IN ('p', 'u', 'x', 'c')
          AND con.convalidated
          AND con.conislocal
          AND con.conparentid = 0
        ORDER BY
          c.relname,
          CASE con.contype WHEN 'p' THEN 0 WHEN 'u' THEN 1 WHEN 'x' THEN 2 ELSE 3 END,
          con.conname
      SQL

      # Partitions must be created after the tables they belong to.
      in_dependency_order(tables) { |table| table.parent.try { |parent| [parent] } || [] of String }.map do |table|
        table_definition table,
          columns: columns.fetch(table.name) { [] of {String, String} }.map(&.last),
          constraints: constraints.fetch(table.name) { [] of {String, String} }.map(&.last)
      end
    end

    struct Table
      include DB::Serializable

      getter name : String
      getter? unlogged : Bool
      getter parent : String?
      getter partition_bound : String?
      getter partition_key : String?
      getter options : String?
    end

    private def table_definition(table : Table, columns : Array(String), constraints : Array(String)) : String
      String.build do |str|
        str << "CREATE "
        str << "UNLOGGED " if table.unlogged?
        str << "TABLE IF NOT EXISTS " << table.name

        if parent = table.parent
          # Partitions get their columns from the parent table.
          str << " PARTITION OF " << parent
          unless constraints.empty?
            str << " (\n"
            constraints.join(str, ",\n") { |constraint, io| io << "  " << constraint }
            str << "\n)"
          end
          str << ' ' << table.partition_bound
        else
          str << " (\n"
          (columns + constraints).join(str, ",\n") { |line, io| io << "  " << line }
          str << "\n)"
        end

        if partition_key = table.partition_key
          str << " PARTITION BY " << partition_key
        end
        if options = table.options
          str << " WITH (" << options << ')'
        end
        str << ';'
      end
    end

    private def query_migrations(db) : Array(String)
      table_exists = db.query_one <<-SQL, as: Bool
        SELECT to_regclass('public.schema_migrations') IS NOT NULL
      SQL
      return [] of String unless table_exists

      migrations = db.query_all <<-SQL, as: String
        -- The Z keeps the timestamp from being read in the loading
        -- session's time zone.
        SELECT format('(%L, %L)', name, (added_at AT TIME ZONE 'UTC')::text || 'Z')
        FROM schema_migrations
        ORDER BY added_at DESC
      SQL
      return [] of String if migrations.empty?

      [
        String.build do |str|
          str << "INSERT INTO schema_migrations (name, added_at)\n"
          str << "VALUES\n"
          migrations.join(str, ",\n") { |row, io| io << "  " << row }
          str << ';'
        end,
      ]
    end

    private def view_definitions(db) : Array(String)
      views = db.query_all <<-SQL, as: View
        SELECT
          quote_ident(c.relname) AS name,
          c.relkind = 'm' AS materialized,
          c.relispopulated AS populated,
          rtrim(pg_get_viewdef(c.oid, true), E'; \\n') AS query,
          array_to_string(c.reloptions, ', ') AS options
        FROM pg_class c
        WHERE c.relnamespace = 'public'::regnamespace
          AND c.relkind IN ('v', 'm')
          AND #{not_extension_member "pg_class", "c.oid"}
        ORDER BY c.relname
      SQL

      dependencies = db.query_all(<<-SQL, as: {String, String}).group_by(&.first)
        SELECT DISTINCT quote_ident(v.relname), quote_ident(dependency.relname)
        FROM pg_class v
        JOIN pg_rewrite r ON r.ev_class = v.oid
        JOIN pg_depend d
          ON d.classid = 'pg_rewrite'::regclass
          AND d.objid = r.oid
          AND d.refclassid = 'pg_class'::regclass
        JOIN pg_class dependency ON dependency.oid = d.refobjid
        WHERE v.relnamespace = 'public'::regnamespace
          AND v.relkind IN ('v', 'm')
          AND dependency.relkind IN ('v', 'm')
          AND dependency.oid <> v.oid
      SQL

      in_dependency_order(views) do |view|
        dependencies.fetch(view.name) { [] of {String, String} }.map(&.last)
      end.map { |view| view_definition view }
    end

    struct View
      include DB::Serializable

      getter name : String
      getter? materialized : Bool
      getter? populated : Bool
      getter query : String
      getter options : String?
    end

    private def view_definition(view : View) : String
      String.build do |str|
        if view.materialized?
          str << "CREATE MATERIALIZED VIEW IF NOT EXISTS " << view.name
        else
          str << "CREATE OR REPLACE VIEW " << view.name
        end
        if options = view.options
          str << " WITH (" << options << ')'
        end
        str << " AS\n" << view.query
        if view.materialized?
          str << (view.populated? ? "\nWITH DATA" : "\nWITH NO DATA")
        end
        str << ';'
      end
    end

    # Indexes that aren't created by a constraint in CREATE TABLE and aren't
    # the per-partition copies of an index on a partitioned table.
    private def query_indexes(db) : Array(String)
      indexes = db.query_all <<-SQL, as: Index
        SELECT
          quote_ident(t.relname) AS table_name,
          quote_ident(i.relname) AS index_name,
          pg_get_indexdef(i.oid) AS definition
        FROM pg_index x
        JOIN pg_class i ON i.oid = x.indexrelid
        JOIN pg_class t ON t.oid = x.indrelid
        WHERE t.relnamespace = 'public'::regnamespace
          AND t.relkind IN ('r', 'p', 'm')
          AND NOT i.relispartition
          AND NOT EXISTS (
            SELECT 1
            FROM pg_constraint con
            WHERE con.conindid = x.indexrelid
              AND con.conrelid = x.indrelid
              AND con.contype IN ('p', 'u', 'x')
          )
          AND #{not_extension_member "pg_class", "t.oid"}
        ORDER BY t.relname, i.relname
      SQL

      indexes.map { |index| index_definition index }
    end

    struct Index
      include DB::Serializable

      getter table_name : String
      getter index_name : String
      getter definition : String
    end

    # pg_get_indexdef() always schema-qualifies the table and says `ON ONLY`
    # for indexes on partitioned tables, which would keep the index from
    # being created on the partitions. Rewrite the start of the definition to
    # drop both and add IF NOT EXISTS.
    private def index_definition(index : Index) : String
      prefix = /\ACREATE (UNIQUE )?INDEX #{Regex.escape index.index_name} ON (?:ONLY )?public\.#{Regex.escape index.table_name} /
      if match = prefix.match(index.definition)
        "CREATE #{match[1]?}INDEX IF NOT EXISTS #{index.index_name} ON #{index.table_name} #{match.post_match};"
      else
        "#{index.definition};"
      end
    end

    # Foreign keys, plus any constraint that was added as NOT VALID, which
    # CREATE TABLE can't express.
    private def query_deferred_constraints(db) : Array(String)
      db.query_all <<-SQL, as: String
        SELECT format('ALTER TABLE %I ADD CONSTRAINT %I %s;', c.relname, con.conname, pg_get_constraintdef(con.oid))
        FROM pg_constraint con
        JOIN pg_class c ON c.oid = con.conrelid
        WHERE c.relnamespace = 'public'::regnamespace
          AND c.relkind IN ('r', 'p')
          AND (con.contype = 'f' OR (con.contype IN ('p', 'u', 'x', 'c') AND NOT con.convalidated))
          AND con.conislocal
          AND con.conparentid = 0
        ORDER BY c.relname, con.conname
      SQL
    end

    private def query_triggers(db) : Array(String)
      db.query_all <<-SQL, as: String
        SELECT
          CASE
            WHEN tg.tgconstraint = 0
              THEN regexp_replace(pg_get_triggerdef(tg.oid, true), '^CREATE TRIGGER ', 'CREATE OR REPLACE TRIGGER ')
            ELSE pg_get_triggerdef(tg.oid, true)
          END || ';'
        FROM pg_trigger tg
        JOIN pg_class c ON c.oid = tg.tgrelid
        WHERE NOT tg.tgisinternal
          AND tg.tgparentid = 0
          AND c.relnamespace = 'public'::regnamespace
          AND #{not_extension_member "pg_class", "c.oid"}
        ORDER BY c.relname, tg.tgname
      SQL
    end

    # Orders items so each comes after the items it depends on, otherwise
    # keeping their original order. Dependencies on names that aren't in
    # `items` are ignored.
    private def in_dependency_order(items : Array(T), & : T -> Array(String)) : Array(T) forall T
      names = items.map(&.name).to_set
      done = Set(String).new
      sorted = Array(T).new(items.size)
      remaining = items

      until remaining.empty?
        ready, remaining = remaining.partition do |item|
          yield(item).all? { |name| done.includes?(name) || !names.includes?(name) }
        end
        if ready.empty?
          raise Error.new("Circular dependency between #{remaining.join(", ", &.name)}")
        end

        ready.each { |item| done << item.name }
        sorted.concat ready
      end

      sorted
    end
  end
end

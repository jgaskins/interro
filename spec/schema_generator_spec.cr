require "./spec_helper"
require "./config"
require "../src/schema_generator"
require "uri"

private DROP_FIXTURES = <<-SQL
  DROP FUNCTION IF EXISTS sg_all_accounts();
  DROP MATERIALIZED VIEW IF EXISTS sg_account_counts;
  DROP VIEW IF EXISTS sg_aa_active_emails;
  DROP VIEW IF EXISTS sg_active_accounts;
  DROP TABLE IF EXISTS sg_readings, sg_right_a, sg_right_b, sg_left_a, sg_left_b, sg_events, sg_accounts, "order";
  DROP FUNCTION IF EXISTS sg_touch();
  DROP SEQUENCE IF EXISTS sg_counter;
  DROP TYPE IF EXISTS sg_pair;
  DROP DOMAIN IF EXISTS sg_positive;
  DROP TYPE IF EXISTS sg_status;
  DELETE FROM schema_migrations WHERE name LIKE '%it''s_quoted';
SQL

private FIXTURES = <<-SQL
  CREATE TYPE sg_status AS ENUM ('active', 'it''s complicated');
  CREATE DOMAIN sg_positive AS integer CONSTRAINT sg_positive_check CHECK (VALUE > 0);
  CREATE TYPE sg_pair AS (left_value integer, right_value text);
  CREATE SEQUENCE sg_counter START WITH 100 INCREMENT BY 5;

  CREATE FUNCTION sg_touch() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    NEW.updated_at := now();
    RETURN NEW;
  END
  $$;

  CREATE TABLE sg_accounts (
    id serial PRIMARY KEY,
    region integer NOT NULL,
    code varchar(20) NOT NULL,
    price numeric(10, 2) CONSTRAINT sg_accounts_price_check CHECK (price >= 0),
    quantity sg_positive,
    ticket integer NOT NULL DEFAULT nextval('sg_counter'),
    tags text[],
    status sg_status NOT NULL DEFAULT 'active',
    b integer,
    a integer,
    email text,
    name text COLLATE "C",
    deleted_at timestamptz,
    updated_at timestamptz,
    CONSTRAINT sg_accounts_region_code_key UNIQUE (region, code)
  );
  CREATE INDEX sg_accounts_a_b ON sg_accounts (a, b);
  CREATE INDEX sg_accounts_lower_email ON sg_accounts (lower(email));
  CREATE UNIQUE INDEX sg_accounts_live_email ON sg_accounts (email) WHERE deleted_at IS NULL;
  CREATE INDEX sg_accounts_tags ON sg_accounts USING gin (tags);
  CREATE INDEX sg_accounts_deleted_at ON sg_accounts (deleted_at DESC) INCLUDE (email);
  CREATE TRIGGER sg_accounts_touch BEFORE UPDATE ON sg_accounts FOR EACH ROW EXECUTE FUNCTION sg_touch();

  CREATE TABLE sg_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    region integer,
    code varchar(20),
    amount integer,
    doubled integer GENERATED ALWAYS AS (amount * 2) STORED,
    CONSTRAINT sg_events_account_fkey FOREIGN KEY (region, code) REFERENCES sg_accounts (region, code)
  );
  ALTER TABLE sg_events ADD CONSTRAINT sg_events_amount_check CHECK (amount > 0) NOT VALID;

  -- Foreign keys with the same name on different tables
  CREATE TABLE sg_left_a (id integer PRIMARY KEY);
  CREATE TABLE sg_left_b (id integer PRIMARY KEY);
  CREATE TABLE sg_right_a (x integer, CONSTRAINT sg_same_name FOREIGN KEY (x) REFERENCES sg_left_a (id));
  CREATE TABLE sg_right_b (y integer, CONSTRAINT sg_same_name FOREIGN KEY (y) REFERENCES sg_left_b (id) ON DELETE CASCADE);

  -- Names that must be quoted
  CREATE TABLE "order" ("user" integer, "group" text, "MixedCase" text);

  -- The partition's name sorts before its parent's
  CREATE TABLE sg_readings (id integer, taken_on date NOT NULL, PRIMARY KEY (id, taken_on)) PARTITION BY RANGE (taken_on);
  CREATE TABLE sg_2026_readings PARTITION OF sg_readings FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
  CREATE INDEX sg_readings_taken_on ON sg_readings (taken_on);

  -- sg_aa_active_emails sorts before the view it selects from
  CREATE VIEW sg_active_accounts AS SELECT id, email FROM sg_accounts WHERE deleted_at IS NULL;
  CREATE VIEW sg_aa_active_emails AS SELECT email FROM sg_active_accounts;
  CREATE MATERIALIZED VIEW sg_account_counts AS SELECT status, count(*) AS total FROM sg_accounts GROUP BY status;
  CREATE UNIQUE INDEX sg_account_counts_status ON sg_account_counts (status);

  -- Returns a table's row type, so it can't be created before the table
  CREATE FUNCTION sg_all_accounts() RETURNS SETOF sg_accounts LANGUAGE sql AS $$ SELECT * FROM sg_accounts $$;
SQL

# Runs SQL that contains more than one statement.
private def exec_all(db : DB::Database, sql : String) : Nil
  db.using_connection { |connection| connection.as(PG::Connection).exec_all sql }
end

private def generate_schema(db : DB::Database = Interro::CONFIG.write_db) : String
  io = IO::Memory.new
  Interro::SchemaGenerator.new(db).extract_schema(io)
  io.to_s
end

private def with_empty_database(&)
  name = "interro_schema_generator_#{Random::Secure.hex(4)}"
  admin = Interro::CONFIG.write_db
  admin.exec "CREATE DATABASE #{name}"

  uri = URI.parse(ENV.fetch("DATABASE_URL", "postgres:///"))
  uri.path = "/#{name}"
  db = DB.open(uri)
  begin
    yield db
  ensure
    db.close
    admin.exec "DROP DATABASE IF EXISTS #{name} WITH (FORCE)"
  end
end

describe Interro::SchemaGenerator do
  before_all do
    Interro::CONFIG.write_db.exec <<-SQL
      CREATE TABLE IF NOT EXISTS schema_migrations (
        name TEXT UNIQUE NOT NULL,
        added_at TIMESTAMPTZ UNIQUE NOT NULL
      )
    SQL
    exec_all Interro::CONFIG.write_db, DROP_FIXTURES
    exec_all Interro::CONFIG.write_db, FIXTURES

    # Insert some dummy migrations so they appear in the schema
    Interro::CONFIG.write_db.exec <<-SQL
      INSERT INTO schema_migrations (name, added_at)
      VALUES
        ('2023_01_01_12_00_00_000000000-init', '2023-01-01 12:00:00Z'),
        ('2023_01_02_12_00_00_000000000-add_something', '2023-01-02 12:00:00Z'),
        ('2023_01_03_12_00_00_000000000-it''s_quoted', '2023-01-03 12:00:00Z')
      ON CONFLICT DO NOTHING;
    SQL
  end

  after_all do
    exec_all Interro::CONFIG.write_db, DROP_FIXTURES
  end

  describe "#extract_schema" do
    it "writes SQL that recreates the same schema in an empty database" do
      schema = generate_schema

      with_empty_database do |db|
        exec_all db, schema
        generate_schema(db).should eq schema
      end
    end

    it "writes nothing but the header for an empty database" do
      with_empty_database do |db|
        generate_schema(db).should eq "-- Generated Schema\n"
      end
    end

    it "quotes extension names" do
      generate_schema.should contain %{CREATE EXTENSION IF NOT EXISTS "uuid-ossp";}
    end

    it "writes tables with their columns and constraints" do
      generate_schema.should contain <<-SQL
        CREATE TABLE IF NOT EXISTS users (
          id uuid NOT NULL DEFAULT gen_random_uuid(),
          email text NOT NULL,
          name text NOT NULL,
          deactivated_at timestamp with time zone,
          created_at timestamp with time zone NOT NULL DEFAULT now(),
          updated_at timestamp with time zone NOT NULL DEFAULT now(),
          CONSTRAINT users_pkey PRIMARY KEY (id),
          CONSTRAINT users_email_key UNIQUE (email)
        );
        SQL
    end

    it "writes column types, collations, and defaults" do
      schema = generate_schema

      schema.should contain "  code character varying(20) NOT NULL,\n"
      schema.should contain "  price numeric(10,2),\n"
      schema.should contain "  tags text[],\n"
      schema.should contain "  name text COLLATE \"C\",\n"
      schema.should contain "  status sg_status NOT NULL DEFAULT 'active'::sg_status,\n"
      schema.should contain "  CONSTRAINT sg_accounts_price_check CHECK ((price >= (0)::numeric))\n"
    end

    it "writes identity and generated columns" do
      schema = generate_schema

      schema.should contain "  id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,\n"
      schema.should contain "  doubled integer GENERATED ALWAYS AS ((amount * 2)) STORED,\n"
    end

    it "quotes table and column names" do
      generate_schema.should contain <<-SQL
        CREATE TABLE IF NOT EXISTS "order" (
          "user" integer,
          "group" text,
          "MixedCase" text
        );
        SQL
    end

    it "writes enum, domain, and composite types" do
      schema = generate_schema

      schema.should contain "CREATE TYPE sg_status AS ENUM ('active', 'it''s complicated');"
      schema.should contain "CREATE DOMAIN sg_positive AS integer CONSTRAINT sg_positive_check CHECK ((VALUE > 0));"
      schema.should contain "CREATE TYPE sg_pair AS (left_value integer, right_value text);"
    end

    it "writes sequences and which columns own them" do
      schema = generate_schema

      schema.should contain "CREATE SEQUENCE IF NOT EXISTS sg_counter AS bigint INCREMENT BY 5 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 100 CACHE 1;"
      schema.should contain "CREATE SEQUENCE IF NOT EXISTS sg_accounts_id_seq AS integer"
      schema.should contain "ALTER SEQUENCE sg_accounts_id_seq OWNED BY sg_accounts.id;"
      # Identity columns create their own sequences
      schema.should_not contain "sg_events_id_seq"
    end

    it "writes migrations with escaped names and unambiguous timestamps" do
      schema = generate_schema

      schema.should contain "INSERT INTO schema_migrations (name, added_at)\nVALUES\n"
      schema.should contain "('2023_01_03_12_00_00_000000000-it''s_quoted', '2023-01-03 12:00:00Z')"
      schema.should contain "('2023_01_02_12_00_00_000000000-add_something', '2023-01-02 12:00:00Z')"
      schema.should contain "('2023_01_01_12_00_00_000000000-init', '2023-01-01 12:00:00Z')"
    end

    it "writes indexes exactly as they are defined" do
      schema = generate_schema

      schema.should contain "CREATE INDEX IF NOT EXISTS index_users_on_created_at ON users USING btree (created_at);"
      schema.should contain "CREATE INDEX IF NOT EXISTS sg_accounts_a_b ON sg_accounts USING btree (a, b);"
      schema.should contain "CREATE INDEX IF NOT EXISTS sg_accounts_lower_email ON sg_accounts USING btree (lower(email));"
      schema.should contain "CREATE UNIQUE INDEX IF NOT EXISTS sg_accounts_live_email ON sg_accounts USING btree (email) WHERE (deleted_at IS NULL);"
      schema.should contain "CREATE INDEX IF NOT EXISTS sg_accounts_tags ON sg_accounts USING gin (tags);"
      schema.should contain "CREATE INDEX IF NOT EXISTS sg_accounts_deleted_at ON sg_accounts USING btree (deleted_at DESC) INCLUDE (email);"
      # Indexes that back constraints are created by CREATE TABLE
      schema.should_not contain "INDEX IF NOT EXISTS users_pkey"
    end

    it "writes each foreign key once, with all of its columns" do
      schema = generate_schema

      schema.should contain "ALTER TABLE notifications ADD CONSTRAINT notifications_user_id_fkey FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;"
      schema.should contain "ALTER TABLE sg_events ADD CONSTRAINT sg_events_account_fkey FOREIGN KEY (region, code) REFERENCES sg_accounts(region, code);"
      schema.should contain "ALTER TABLE sg_right_a ADD CONSTRAINT sg_same_name FOREIGN KEY (x) REFERENCES sg_left_a(id);"
      schema.should contain "ALTER TABLE sg_right_b ADD CONSTRAINT sg_same_name FOREIGN KEY (y) REFERENCES sg_left_b(id) ON DELETE CASCADE;"
      schema.scan("ADD CONSTRAINT sg_same_name").size.should eq 2
      schema.scan("ADD CONSTRAINT sg_events_account_fkey").size.should eq 1
    end

    it "adds constraints that were added as NOT VALID after creating the table" do
      generate_schema.should contain "ALTER TABLE sg_events ADD CONSTRAINT sg_events_amount_check CHECK ((amount > 0)) NOT VALID;"
    end

    it "writes partitioned tables before their partitions" do
      schema = generate_schema

      schema.should contain ") PARTITION BY RANGE (taken_on);"
      schema.should contain "CREATE TABLE IF NOT EXISTS sg_2026_readings PARTITION OF sg_readings FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');"
      schema.index!("TABLE IF NOT EXISTS sg_readings (").should be < schema.index!("TABLE IF NOT EXISTS sg_2026_readings")
      schema.should contain "CREATE INDEX IF NOT EXISTS sg_readings_taken_on ON sg_readings USING btree (taken_on);"
      # Created automatically for each partition
      schema.should_not contain "sg_2026_readings_taken_on_idx"
    end

    it "writes views after the views they depend on" do
      schema = generate_schema

      schema.should contain "CREATE OR REPLACE VIEW sg_active_accounts AS\n"
      schema.should contain "CREATE MATERIALIZED VIEW IF NOT EXISTS sg_account_counts AS\n"
      schema.should contain "CREATE UNIQUE INDEX IF NOT EXISTS sg_account_counts_status ON sg_account_counts USING btree (status);"
      schema.index!("VIEW sg_active_accounts").should be < schema.index!("VIEW sg_aa_active_emails")
    end

    it "writes functions and triggers" do
      schema = generate_schema

      schema.should contain "SET check_function_bodies = false;"
      schema.should contain "CREATE OR REPLACE FUNCTION public.sg_touch()\n RETURNS trigger\n"
      schema.should contain "CREATE OR REPLACE TRIGGER sg_accounts_touch BEFORE UPDATE ON sg_accounts FOR EACH ROW EXECUTE FUNCTION sg_touch();"
      # It returns the table's row type, so it goes after the table
      schema.index!("TABLE IF NOT EXISTS sg_accounts (").should be < schema.index!("FUNCTION public.sg_all_accounts()")
    end

    it "handles tables whose names collide with tables in other schemas" do
      # information_schema.domains also exists
      Interro::CONFIG.write_db.exec "CREATE TABLE IF NOT EXISTS domains (name text NOT NULL)"

      begin
        generate_schema.should match(/CREATE TABLE IF NOT EXISTS domains \(\n\s+name text NOT NULL\n\);/m)
      ensure
        Interro::CONFIG.write_db.exec "DROP TABLE IF EXISTS domains"
      end
    end
  end

  describe "#save_schema" do
    it "saves the schema to the given file path" do
      path = File.join(Dir.tempdir, "schema-#{UUID.random}.sql")
      generator = Interro::SchemaGenerator.new(Interro::CONFIG.write_db)
      generator.save_schema(path)

      begin
        content = File.read(path)
        content.should contain("CREATE TABLE IF NOT EXISTS users")
        content.should contain("ALTER TABLE notifications ADD CONSTRAINT notifications_user_id_fkey FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;")
      ensure
        File.delete(path)
      end
    end
  end
end

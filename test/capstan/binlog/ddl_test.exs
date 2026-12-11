defmodule Capstan.Binlog.DdlTest do
  use ExUnit.Case, async: true

  alias Capstan.Binlog.Ddl
  alias Capstan.SchemaChange

  @gtid "3e11fa47-71ca-11e1-9e33-c80aa9429562:1"
  @query %{schema: "catalog", sql_mode: 0, client_collation: 255, error_code: 0}
  @table {"catalog", "items"}
  @parent {"reference", "parent"}

  defp classify(sql, context \\ %{}) do
    query = @query |> Map.merge(context) |> Map.put(:sql, sql)
    Ddl.classify(query, "8.4.13", @gtid)
  end

  describe "classified table DDL" do
    for {sql, kind, objects, effects} <- [
          {"CREATE TABLE items (LIKE reference.parent)", :create_table, [@table, @parent], []},
          {"CREATE TABLE items (id INT, FOREIGN KEY (id) REFERENCES reference.parent (id))",
           :create_table, [@table, @parent], []},
          {"CREATE TABLE items (id INT) ENGINE=InnoDB PARTITION BY HASH(id)", :create_table,
           [@table], []},
          {"DROP TEMPORARY TABLE IF EXISTS items", :drop_table, [@table], [:remove]},
          {"DROP VIEW IF EXISTS items, reference.parent CASCADE", :drop_view, [@table, @parent],
           []},
          {"TRUNCATE items", :truncate, [@table], [:remove]},
          {"CREATE UNIQUE INDEX ix USING BTREE ON items (id)", :create_index, [@table], []},
          {"CREATE FULLTEXT INDEX ix ON items (name)", :create_index, [@table], []},
          {"CREATE SPATIAL INDEX ix ON items (shape)", :create_index, [@table], []},
          {"DROP INDEX ix ON items ALGORITHM=INPLACE LOCK=NONE", :drop_index, [@table], []},
          {"ALTER TABLE items LOCK=NONE", :alter_table, [@table], []},
          {"ALTER TABLE items EXCHANGE PARTITION p WITH TABLE reference.parent", :alter_table,
           [@table, @parent], [:move]},
          {"ALTER TABLE items LOCK=DEFAULT, EXCHANGE PARTITION p WITH TABLE reference.parent WITH VALIDATION",
           :alter_table, [@table, @parent], [:move]},
          {"ALTER TABLE items ADD PARTITION (PARTITION p VALUES LESS THAN (50))", :alter_table,
           [@table], []},
          {"ALTER TABLE items PARTITION BY HASH(id)", :alter_table, [@table], [:rewrite]},
          {"ALTER TABLE items REMOVE PARTITIONING", :alter_table, [@table], [:rewrite]},
          {"ALTER TABLE items DROP COLUMN extra PARTITION BY HASH(id)", :alter_table, [@table],
           [:rewrite]},
          {"ALTER TABLE items ENGINE=InnoDB REMOVE PARTITIONING", :alter_table, [@table],
           [:replace, :rewrite]},
          {"ALTER TABLE items FORCE, PARTITION BY HASH(id)", :alter_table, [@table], [:rewrite]},
          {"ALTER TABLE items RENAME TO archive.items, DROP extra, ENGINE=BLACKHOLE",
           :rename_table, [@table, {"archive", "items"}], [:move, :rewrite, :remove]},
          {"ALTER TABLE items DROP COLUMN extra", :alter_table, [@table], [:rewrite]},
          {"ALTER TABLE items ADD CONSTRAINT fk FOREIGN KEY (id) REFERENCES reference.parent (id)",
           :alter_table, [@table, @parent], []},
          {"ALTER TABLE items ADD (parent_id INT REFERENCES reference.parent (id))", :alter_table,
           [@table, @parent], [:rewrite]},
          {"ALTER TABLE items CHANGE old_id id BIGINT, MODIFY name VARCHAR(64)", :alter_table,
           [@table], [:rewrite]},
          {"ALTER TABLE items ALTER COLUMN id SET DEFAULT 7, ALTER INDEX ix INVISIBLE",
           :alter_table, [@table], []},
          {"ALTER TABLE items CONVERT TO CHARACTER SET utf8mb4", :alter_table, [@table],
           [:rewrite]},
          {"ALTER TABLE items FORCE, ENGINE=InnoDB, MODIFY id BIGINT", :alter_table, [@table],
           [:rewrite, :replace]},
          {"ALTER TABLE items ENABLE KEYS", :alter_table, [@table], []},
          {"ALTER TABLE items DISABLE KEYS", :alter_table, [@table], []},
          {"ALTER TABLE items ENGINE=`bLaCkHoLe`", :alter_table, [@table], [:remove]},
          {"ALTER TABLE items ENGINE=`InnoDB`", :alter_table, [@table], [:replace]},
          {"ALTER TABLE items ENGINE=DEFAULT", :alter_table, [@table], [:remove, :replace]},
          {"ALTER TABLE items UNION=(reference.parent, next_items)", :alter_table,
           [@table, @parent, {"catalog", "next_items"}], [:replace]},
          {"ALTER TABLE items DEFAULT CHARACTER SET utf8mb4", :alter_table, [@table], []},
          {"ALTER TABLE items CHARACTER SET=utf8mb4", :alter_table, [@table], []},
          {"ALTER TABLE items DEFAULT CHARSET=utf8mb4 DEFAULT COLLATE=utf8mb4_bin", :alter_table,
           [@table], []},
          {"ALTER TABLE items DATA DIRECTORY='/mysql/data' INDEX DIRECTORY='/mysql/index'",
           :alter_table, [@table], []},
          {"ALTER TABLE items TABLESPACE general_space STORAGE DISK", :alter_table, [@table],
           [:replace]},
          {"ALTER TABLE items TABLESPACE general_space", :alter_table, [@table], [:replace]}
        ] do
      test sql do
        objects = unquote(Macro.escape(objects))
        [{schema, table} | _] = objects

        assert classify(unquote(sql)) == %SchemaChange{
                 kind: unquote(kind),
                 schema: schema,
                 table: table,
                 gtid: @gtid,
                 objects: objects,
                 row_effects: unquote(effects)
               }
      end
    end

    test "a qualified target needs no default database" do
      assert classify("TRUNCATE TABLE reference.parent", %{schema: ""}) == %SchemaChange{
               kind: :truncate,
               schema: "reference",
               table: "parent",
               gtid: @gtid,
               objects: [@parent],
               row_effects: [:remove]
             }
    end
  end

  describe "database and account DDL" do
    for {sql, kind, schema, objects, effects} <- [
          {"CREATE DATABASE archive", :create_database, "archive", [], []},
          {"CREATE SCHEMA IF NOT EXISTS archive", :create_database, "archive", [], []},
          {"DROP DATABASE archive", :drop_database, "archive", :unknown, [:remove]},
          {"DROP SCHEMA IF EXISTS archive", :drop_database, "archive", :unknown, [:remove]},
          {"CREATE ROLE 'archive_reader'", :other, nil, [], []},
          {"ALTER USER 'reader' ACCOUNT LOCK", :other, nil, [], []},
          {"DROP ROLE 'archive_reader'", :other, nil, [], []},
          {"RENAME USER 'reader' TO 'observer'", :other, nil, [], []}
        ] do
      test sql do
        assert classify(unquote(sql)) == %SchemaChange{
                 kind: unquote(kind),
                 schema: unquote(schema),
                 table: nil,
                 gtid: @gtid,
                 objects: unquote(objects),
                 row_effects: unquote(effects)
               }
      end
    end
  end

  describe "refusals discard partial targets and effects" do
    for {sql, context} <- [
          {"DROP TABLE items", %{error_code: 1051}},
          {"DROP TABLE reference.parent, items", %{schema: ""}},
          {"TRUNCATE items", %{schema: <<255>>}},
          {"DROP TABLE ''", %{}},
          {"DROP TABLE ``", %{}},
          {"DROP TABLE reference.'parent'", %{}},
          {"DROP TABLE 'reference'.parent", %{}},
          {"DROP TABLE items WRONG", %{}},
          {"DROP TABLE items RESTRICT CASCADE", %{}},
          {"TRUNCATE TABLE items trailing", %{}},
          {"RENAME TABLE items AS archive", %{}},
          {"RENAME TABLE items TO archive trailing", %{}},
          {"RENAME TABLE items TO archive, other TO", %{}},
          {"CREATE TABLE items SELECT id FROM reference.parent", %{}},
          {"CREATE TABLE items LIKE reference.parent trailing", %{}},
          {"CREATE TABLE items (id INT, FOREIGN KEY (id) REFERENCES 'parent' (id))", %{}},
          {"CREATE TABLE items (id INT) UNKNOWN_OPTION=1", %{}},
          {"CREATE INDEX", %{}},
          {"CREATE INDEX 'ix' ON items (id)", %{}},
          {"CREATE INDEX ix items (id)", %{}},
          {"CREATE UNIQUE INDEX ix USING BTREE ON items", %{}},
          {"DROP INDEX 'ix' ON items", %{}},
          {"DROP INDEX ix ON items LOCK=", %{}},
          {"DROP INDEX ix ON items ENGINE=BLACKHOLE", %{}},
          {"DROP DATABASE archive trailing", %{}},
          {"DROP DATABASE 'archive'", %{}},
          {"CREATE SCHEMA", %{}},
          {"CREATE DATABASE 'archive'", %{}},
          {"ALTER TABLE items", %{}},
          {"ALTER TABLE items DROP PARTITION", %{}},
          {"ALTER TABLE items DROP PARTITION p,", %{}},
          {"ALTER TABLE items TRUNCATE PARTITION 'p'", %{}},
          {"ALTER TABLE items TRUNCATE PARTITION p trailing", %{}},
          {"ALTER TABLE items IMPORT PARTITION p", %{}},
          {"ALTER TABLE items EXCHANGE PARTITION 'p' WITH TABLE reference.parent", %{}},
          {"ALTER TABLE items EXCHANGE PARTITION p WITH TABLE 'parent'", %{}},
          {"ALTER TABLE items EXCHANGE PARTITION p WITH TABLE reference.parent VALIDATION", %{}},
          {"ALTER TABLE items EXCHANGE PARTITION p WITH TABLE reference.parent UNKNOWN VALIDATION",
           %{}},
          {"ALTER TABLE items FORCE,", %{}},
          {"ALTER TABLE items UNSUPPORTED, FORCE", %{}},
          {"ALTER TABLE items RENAME AS", %{}},
          {"ALTER TABLE items RENAME TO archive trailing", %{}},
          {"ALTER TABLE items FORCE, DROP PARTITION p", %{}},
          {"ALTER TABLE items DROP COLUMN extra trailing", %{}},
          {"ALTER TABLE items DROP COLUMN 'extra'", %{}},
          {"ALTER TABLE items ADD FOREIGN KEY (id) REFERENCES 'parent' (id)", %{}},
          {"ALTER TABLE items ADD COLUMN id INT REFERENCES 'parent' (id)", %{}},
          {"ALTER TABLE items ADD (id INT REFERENCES 'parent' (id))", %{}},
          {"ALTER TABLE items ENGINE=", %{}},
          {"ALTER TABLE items UNION=(reference.parent, 'next_items')", %{}},
          {"ALTER TABLE items UNION=(reference.parent trailing)", %{}},
          {"ALTER TABLE items UNION=reference", %{}},
          {"ALTER TABLE items TABLESPACE 'general_space'", %{}},
          {"ALTER TABLE items COMMENT=", %{}},
          {"DROP TABLE items /*!80000", %{}}
        ] do
      test "#{sql} with #{inspect(context)}" do
        assert classify(unquote(sql), unquote(Macro.escape(context))) == %SchemaChange{
                 kind: :unknown,
                 gtid: @gtid,
                 schema: nil,
                 table: nil,
                 objects: :unknown,
                 row_effects: :unknown
               }
      end
    end
  end
end

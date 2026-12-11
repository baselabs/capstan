defmodule Capstan.SchemaChange do
  @moduledoc """
  A self-committing MySQL DDL transaction's names and possible effects.

  `objects` lists qualified table or view names in statement order. Each unqualified name uses
  the QUERY event's default database. Rename pairs appear as source, destination, with
  repeated names kept for swaps. A partition exchange lists the partitioned table first
  and its exchange partner second. Names include explicit table references, which may be
  read-only, as in `CREATE TABLE ... LIKE`.

  `schema` and `table` identify the primary object, the first entry in `objects`.
  Database DDL carries the database name in `schema` and `nil` in `table`. A database
  drop has `objects: :unknown` because the event gives no historical table inventory.
  An unclassified statement has `kind: :unknown` with unknown objects and effects,
  including when its quoting or comment syntax depends on unavailable source context.
  `kind: :other` identifies recognized account or role DDL, with an empty table list.

  `row_effects` describes what the statement can do without row events. It can remove
  rows (`:remove`), replace table contents (`:replace`), move rows between named
  objects (`:move`), or change existing row values or shape (`:rewrite`). Several
  effects can occur in one statement. An empty list means no such effect was identified
  for the classified statement. These are statement-level effects. Table contents, the
  storage engine, and conditional clauses can determine the actual impact.

  The statement text and literal values are discarded before delivery. `gtid` identifies
  the transaction.
  """

  @type kind ::
          :alter_table
          | :create_table
          | :drop_table
          | :truncate
          | :rename_table
          | :create_database
          | :drop_database
          | :create_index
          | :drop_index
          | :drop_view
          | :other
          | :unknown

  @type objects :: [{String.t(), String.t()}] | :unknown
  @type row_effects :: [:remove | :replace | :move | :rewrite] | :unknown

  @type t :: %__MODULE__{
          schema: String.t() | nil,
          table: String.t() | nil,
          kind: kind(),
          gtid: String.t(),
          objects: objects(),
          row_effects: row_effects()
        }

  defstruct [:schema, :table, :kind, :gtid, objects: :unknown, row_effects: :unknown]
end

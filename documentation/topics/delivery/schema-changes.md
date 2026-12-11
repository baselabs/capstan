# Schema changes

This page explains how capstan delivers DDL statements and how a sink decides what each one means
for the data it keeps. Read it if your sink mirrors tables, caches table structure, or must notice
statements that change rows without row events.

## What arrives

MySQL logs DDL as a statement in its own self-committing transaction. capstan delivers each one to
`handle_schema_change/2` as a `Capstan.SchemaChange`, with the position that includes it, and records
it in the checkpoint only after the callback returns `:ok`. A returned `{:error, reason}` halts the
pipeline with `{:sink_error, reason}` before the checkpoint moves, so the statement is delivered
again after a restart.

The statement text and its literal values never reach the sink. Instead the struct describes what the
statement names and what it can do:

| Field | Meaning |
| --- | --- |
| `kind` | `:create_table`, `:alter_table`, `:drop_table`, `:truncate`, `:rename_table`, `:create_index`, `:drop_index`, `:drop_view`, `:create_database`, `:drop_database`, `:other` (account or role DDL) or `:unknown` |
| `objects` | the `{schema, table}` names the statement touches, in statement order, or `:unknown` |
| `row_effects` | what the statement can do to rows without row events: `:remove`, `:replace`, `:move`, `:rewrite`, or `:unknown` |
| `schema`, `table` | the first entry of `objects`; for database DDL, the database name and `nil` |
| `gtid` | the transaction's GTID |

The exact rules for each field, including rename pairs, partition exchanges and unqualified names,
are in `Capstan.SchemaChange`.

## Handle a change

A sink that mirrors tables checks every listed object it keeps and refuses what it cannot reconcile.
Return a value-free reason: it appears in telemetry and logs.

```elixir
@impl Capstan.Sink
def handle_schema_change(%Capstan.SchemaChange{kind: :unknown}, _position),
  do: {:error, :unclassified_ddl}

def handle_schema_change(%Capstan.SchemaChange{objects: :unknown}, _position),
  do: {:error, :ddl_scope_unknown}

def handle_schema_change(%Capstan.SchemaChange{objects: objects, row_effects: effects}, _position) do
  mirrored = Enum.filter(objects, &MyApp.Mirror.tracked?/1)

  cond do
    mirrored == [] -> :ok
    effects == [] -> MyApp.Mirror.refresh_structure(mirrored)
    true -> MyApp.Mirror.resync(mirrored, effects)
  end
end
```

`row_effects` lists what a statement can do, not what it did. `DROP TABLE` reports `:remove` even
when the table was empty, and `ALTER TABLE ... ENGINE=BLACKHOLE` reports `:remove` because rows stop
being stored. An empty list means capstan identified no row effect for a statement it classified.

## During an initial snapshot

While a table's backfill is unfinished, a statement that names it halts the pipeline with
`:snapshot_schema_drifted`, because the rows already delivered may no longer match the table. A
statement with `objects: :unknown`, such as `DROP DATABASE`, halts while any table is unfinished.
Names are compared without ASCII case, because capstan cannot read the source's identifier casing.
See [Initial snapshot](../snapshots/initial-snapshot.md).

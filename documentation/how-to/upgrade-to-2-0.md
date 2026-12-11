# Upgrading to 2.0

This guide lists every change a 1.x pipeline needs to run on capstan 2.0, with the code before and
after. Two contracts changed: the values in snapshot records, and the fields of
`Capstan.SchemaChange`. Configuration, checkpoints and stored snapshot state carry over unchanged.

## 1. Update the dependency

```elixir
# before
{:capstan, "~> 1.3"}

# after
{:capstan, "~> 2.0"}
```

Then run `mix deps.update capstan`.

## 2. Snapshot records carry typed values

In 1.x, `handle_snapshot/2` received every non-`NULL` column as the string MySQL's text protocol
returns, while streamed records carried typed values. In 2.0 both carry the same typed values,
described in `Capstan.Change`. Remove the parsing from snapshot handling:

```elixir
# before
def handle_snapshot(changes, _meta) do
  rows =
    for %{record: r} <- changes do
      %{
        id: String.to_integer(r["id"]),
        amount: Decimal.new(r["amount"]),
        placed_at: NaiveDateTime.from_iso8601!(r["placed_at"]),
        tags: Jason.decode!(r["tags"])
      }
    end

  upsert_orders(rows)
end

# after
def handle_snapshot(changes, _meta) do
  rows =
    for %{record: r} <- changes do
      %{id: r["id"], amount: r["amount"], placed_at: r["placed_at"], tags: r["tags"]}
    end

  upsert_orders(rows)
end
```

If one function serves both callbacks, it no longer needs to tell snapshot rows apart.

## 3. Handle the new and changed values

These apply to streamed and snapshot records alike.

| Column | 1.x stream | 2.0 |
| --- | --- | --- |
| `FLOAT`, `DOUBLE` | halted `:unsupported_column_type` | float |
| `YEAR` | halted | integer |
| `BIT(n)` | halted | `n`-bit bitstring, such as `<<5::size(3)>>` |
| zero `DATE` (`0000-00-00`) | halted | `:zero_date` |
| zero `DATETIME` | halted | `:zero_datetime` |
| zero `TIMESTAMP` | `~U[1970-01-01 00:00:00Z]` | `:zero_datetime` |
| `BINARY(n)` | trailing NUL bytes removed | full `n` bytes, NUL padding kept |
| `JSON` holding an embedded SQL value (`DECIMAL`, date, time, binary) | halted | decoded as MySQL renders it in JSON; a decimal that would lose digits as a float halts |

A sink that matches date and time values must accept the two atoms:

```elixir
# before
defp to_db(%NaiveDateTime{} = value), do: value

# after
defp to_db(%NaiveDateTime{} = value), do: value
defp to_db(:zero_datetime), do: nil
defp to_db(:zero_date), do: nil
```

A sink that used `BINARY(n)` values as keys sees padded values from now on. Rows written by 1.x keep
their unpadded keys, so repair them or pad them when you look them up:

```elixir
key = String.pad_trailing(key, 16, <<0>>)
```

## 4. Schema changes carry objects and effects

`Capstan.SchemaChange` gains `objects` and `row_effects`, and its `kind` values change:

| 1.x `kind` | 2.0 `kind` |
| --- | --- |
| `:other` for renames | `:rename_table` |
| `:other` for `CREATE DATABASE`, `DROP DATABASE` | `:create_database`, `:drop_database` |
| `:other` for `CREATE INDEX`, `DROP INDEX` | `:create_index`, `:drop_index` |
| `:other` for `DROP VIEW` | `:drop_view` |
| `:other` for anything unclassified | `:unknown` |
| (none) | `:other` now means only account and role statements |

`schema` and `table` still name the primary object, but a statement can now touch several tables.
Match on `objects` instead:

```elixir
# before
def handle_schema_change(%Capstan.SchemaChange{schema: s, table: t, kind: :drop_table}, _pos) do
  MyApp.Mirror.drop(s, t)
end

def handle_schema_change(%Capstan.SchemaChange{kind: :other}, _pos), do: :ok

# after
def handle_schema_change(%Capstan.SchemaChange{kind: :drop_table, objects: objects}, _pos) do
  Enum.each(objects, fn {s, t} -> MyApp.Mirror.drop(s, t) end)
end

def handle_schema_change(%Capstan.SchemaChange{kind: :other}, _pos), do: :ok
def handle_schema_change(%Capstan.SchemaChange{kind: :unknown}, _pos), do: {:error, :unclassified_ddl}
```

A sink that ignored every DDL needs no change. A sink that mirrors tables should also read
`row_effects`; see [Schema changes](../topics/delivery/schema-changes.md).

The `[:capstan, :schema_change, :received]` event gains the `objects` metadata key.

## 5. Snapshots halt on more DDL

In 1.x a backfill halted `:snapshot_schema_drifted` only for DDL whose primary table was being
backfilled. In 2.0 it halts for DDL that names any unfinished snapshot table anywhere in `objects`,
compares names without ASCII case, and halts for DDL with unknown scope, such as `DROP DATABASE`,
while any table is unfinished. Schedule schema migrations after the backfill completes.

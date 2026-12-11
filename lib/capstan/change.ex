defmodule Capstan.Change do
  @moduledoc """
  One row change: a row inserted, updated or deleted in a transaction, or a row read by
  the initial snapshot.

  | `op` | `record` | `old_record` | Delivered through |
  | --- | --- | --- | --- |
  | `:insert` | the new row | `nil` | `c:Capstan.Sink.handle_transaction/1` |
  | `:update` | the row after | the row before | `c:Capstan.Sink.handle_transaction/1` |
  | `:delete` | `nil` | the deleted row | `c:Capstan.Sink.handle_transaction/1` |
  | `:snapshot` | the full row | `nil` | `c:Capstan.Sink.handle_snapshot/2` |

  A row is a map from column name (a string) to value. A snapshot row belongs to no
  transaction and carries no GTID.

  ## Column values

  The same stored value has the same Elixir representation in snapshot and stream records.

    * SQL `NULL` is `nil`. Integer types and `YEAR` are integers. `FLOAT` and `DOUBLE` are
      floats with the stored IEEE precision. `DECIMAL` is a `Decimal` with its stored scale.
    * `BIT(n)` is an `n`-bit bitstring.
    * `DATE`, `DATETIME`, `TIMESTAMP` and `TIME` use `Date`, `NaiveDateTime`, UTC
      `DateTime` and `Time`, respectively. A zero date is `:zero_date`. A zero datetime or
      timestamp is `:zero_datetime`. Partly zero dates and times outside `[00:00:00, 24:00:00)`
      halt with a value-free `:unsupported_column_type` reason.
    * Text, blob, `ENUM` and `SET` values are binaries in their original encoding. `SET` uses
      MySQL's comma-separated representation. Fixed-width `BINARY(n)` includes NUL padding.
      Spatial values are the raw SRID-prefixed WKB binary.
    * `JSON` uses Jason's JSON terms, including its integer and float representations.
      Embedded SQL values follow MySQL's JSON representation, with strings for temporal values
      and labeled Base64 for opaque binary values. A JSON number that would lose digits in the
      decimal-to-float round trip halts with `:unsupported_column_type`.

  Capstan never logs column values or attaches them to telemetry, and inspecting a change
  shows only `op`, `schema` and `table`. Column names stay strings, so a wide or hostile
  schema cannot exhaust the atom table.
  """

  @type t :: %__MODULE__{
          op: :insert | :update | :delete | :snapshot,
          schema: String.t(),
          table: String.t(),
          record: map() | nil,
          old_record: map() | nil
        }

  # Rule 1: `record`/`old_record` are row VALUES (user data). Deriving `Inspect` with `only`
  # renders just the structural identity (`op`/`schema`/`table` — the same fields telemetry
  # is allowed to carry) and elides the value maps, so an incidental `inspect/1` of a Change
  # (a logger, a crash dump, a test helper) can never surface a row value.
  @derive {Inspect, only: [:op, :schema, :table]}
  defstruct [:op, :schema, :table, :record, :old_record]
end

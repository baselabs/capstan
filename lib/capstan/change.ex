defmodule Capstan.Change do
  @moduledoc """
  A single row change within a `Capstan.Transaction`.

  `record` is the row AFTER the change — a `column_name => value` map — present
  for `:insert`/`:update` and `nil` for `:delete`. `old_record` is the row BEFORE
  the change, present for `:update`/`:delete` and `nil` for `:insert`.

  `:snapshot` (C2) is a backfill row delivered by the initial-snapshot path, NOT a
  streamed committed change: `record` is the full row, `old_record` is `nil`, and it
  carries no GTID (a snapshot chunk is not a committed transaction — see
  `c:Capstan.Sink.handle_snapshot/2`). It is delivered through `handle_snapshot/2`, never
  `handle_transaction/1`.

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

  Column VALUES are user data (Rule 1) — never logged or attached to telemetry.
  Column NAMES stay strings, never atoms (a wide or attacker-influenced schema
  must not exhaust the atom table).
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

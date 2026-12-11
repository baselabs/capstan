defmodule Capstan.Transaction do
  @moduledoc """
  One committed MySQL transaction, as `c:Capstan.Sink.handle_transaction/1` receives it.

  | Field | Meaning |
  | --- | --- |
  | `gtid` | the transaction's own GTID, `"uuid:gno"` |
  | `position` | the processed position including this transaction; see `Capstan.Position` |
  | `changes` | the row changes, each a `Capstan.Change`, in binlog order |
  | `commit_ts` | the commit time from the binlog, a UTC `DateTime` with second precision |

  `changes` is typed `Enumerable.t()`, not a list, so a later release can deliver a large
  transaction as a single-pass stream without changing the type. Enumerate it once with
  `Enum.reduce/3`, `Enum.each/2`, `for` or a `Stream` pipeline. Never call `length/1` or
  `Enum.count/1` on it, and never enumerate it twice.

  Inspecting a transaction shows only `gtid`, `position` and `commit_ts`, so a log line or
  crash report never prints row values.
  """

  @type t :: %__MODULE__{
          gtid: String.t(),
          position: Capstan.Position.t(),
          changes: Enumerable.t(),
          commit_ts: DateTime.t()
        }

  # Rule 1: `changes` carries row VALUES (user data). Deriving `Inspect` with `only` renders
  # just the structural identity (`gtid`/`position`/`commit_ts`) and elides `changes`, so an
  # incidental `inspect/1` cannot surface a value — and, since `changes` is a possibly
  # single-pass `Enumerable.t()` (see above), never accidentally consumes it either.
  @derive {Inspect, only: [:gtid, :position, :commit_ts]}
  defstruct [:gtid, :position, :changes, :commit_ts]
end

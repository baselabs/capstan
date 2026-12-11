defmodule Capstan.Snapshot.State do
  @moduledoc """
  An initial snapshot's progress, the one value a `Capstan.SnapshotStore` keeps per
  pipeline. Treat it as opaque: store it whole and return it unchanged from
  `c:Capstan.SnapshotStore.read/1`.

  | Field | Meaning |
  | --- | --- |
  | `status` | `:initializing`, then `:snapshotting`, then `:complete`; a complete snapshot never runs again |
  | `p0` | the GTID set the stream starts from, stored so a restart reuses it |
  | `tables` | per-table progress keyed by `{schema, table}` |

  Each table's progress holds a structural fingerprint, its primary key columns and types,
  `pk_cursor` (the key of the last row read, or `:start`), `delivered_pk` (the highest key
  handed to the sink) and `done?`. `delivered_pk` is written before a chunk is delivered and
  `pk_cursor` after, so after a crash between the two, a streamed delete of a delivered row
  still reaches the sink.

  The cursors and fingerprint hold user data. Inspecting the struct shows only `status`
  and `p0`; never log the `tables` map.
  """

  @type pk_cursor :: term() | :start

  @type table_progress :: %{
          fingerprint: String.t(),
          pk_columns: [String.t()],
          pk_types: [atom()],
          pk_cursor: pk_cursor(),
          delivered_pk: pk_cursor(),
          done?: boolean()
        }

  @type t :: %__MODULE__{
          status: :initializing | :snapshotting | :complete,
          p0: String.t() | nil,
          tables: %{optional({String.t(), String.t()}) => table_progress()}
        }

  # Rule 1 (Ch5): `tables` holds row-derived cursors + fingerprints (user data). Rendering
  # only `status`/`p0` (a phase atom + a GTID-set string, both value-free) elides them, so no
  # incidental inspect of the state can leak a cursor.
  @derive {Inspect, only: [:status, :p0]}
  defstruct status: :initializing, p0: nil, tables: %{}
end

defmodule Capstan.Snapshot.Meta do
  @moduledoc """
  Identifies one snapshot chunk, as the second argument of
  `c:Capstan.Sink.handle_snapshot/2`.

  | Field | Meaning |
  | --- | --- |
  | `schema`, `table` | the table the chunk came from |
  | `chunk_seq` | the chunk's sequence number, counted by the reader for its table |
  | `g` | the GTID set read under the chunk's lock, a `Capstan.Gtid` string |
  | `final_chunk?` | `true` on the table's last chunk |

  No field holds a row value, so the struct is safe to log.
  """

  @type t :: %__MODULE__{
          schema: String.t(),
          table: String.t(),
          chunk_seq: non_neg_integer(),
          g: String.t(),
          final_chunk?: boolean()
        }

  defstruct [:schema, :table, :chunk_seq, :g, :final_chunk?]
end

defmodule Capstan.Position do
  @moduledoc """
  A replication position: the GTID set of every processed transaction, plus binlog
  coordinates for diagnostics.

  `gtid_set` is the position (ADR-0001) and the only field a checkpoint stores. `file` and
  `pos` are for logs and debugging; never order or compare positions by them, because
  they move backward after a failover or `RESET BINARY LOGS AND GTIDS` while the GTID set
  moves forward. Test whether a transaction is covered with `Capstan.Gtid.member?/2`.

  `to_persisted/1` and `from_persisted/1` round-trip only `gtid_set`, so a restored
  position always has `file: nil` and `pos: nil`.
  """

  @type t :: %__MODULE__{
          gtid_set: String.t(),
          file: String.t() | nil,
          pos: non_neg_integer() | nil
        }

  defstruct [:gtid_set, :file, :pos]

  @doc """
  Returns the persisted form of `position`: the `gtid_set` string alone.

  `file`/`pos` are diagnostic and are never persisted.
  """
  @spec to_persisted(t()) :: String.t()
  def to_persisted(%__MODULE__{gtid_set: gtid_set}), do: gtid_set

  @doc """
  Builds a `Position` from a persisted `gtid_set` string.

  `file` and `pos` are always `nil`; they are diagnostic and never survive
  persistence.
  """
  @spec from_persisted(String.t()) :: t()
  def from_persisted(gtid_set) when is_binary(gtid_set) do
    %__MODULE__{gtid_set: gtid_set, file: nil, pos: nil}
  end
end

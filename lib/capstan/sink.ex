defmodule Capstan.Sink do
  @moduledoc """
  The behavior your code implements to receive a pipeline's data: committed transactions,
  schema changes, snapshot chunks and, in sink-owned mode, the stored position.

  Every callback is optional in the behavior; `Capstan.start_link/1` checks the ones the
  configuration needs and refuses to start without them:

  | Callback | Required when |
  | --- | --- |
  | `c:handle_transaction/1` | always |
  | `c:handle_schema_change/2` | always |
  | `c:checkpoint/0` | `:checkpoint_store` is left out (sink-owned checkpoints) |
  | `c:handle_snapshot/2` | a `:snapshot` block is configured |
  | `c:handle_batch/2` | `batch: [mode: :sink_owned]` is configured |

  Three rules keep a sink correct:

    * Enumerate `txn.changes` once, in a single pass. It is typed `Enumerable.t()`; never
      call `length/1` or `Enum.count/1` on it, and never enumerate it twice.
    * Test whether a transaction is already applied with `Capstan.Gtid.member?/2`, never by
      comparing GTID numbers: a GTID set can have gaps.
    * The checkpoint records every transaction capstan processed, delivered or filtered, not
      only the ones your sink received.

  Return a value-free `{:error, reason}` from any callback to halt the pipeline before the
  checkpoint moves; the same data is delivered again after a restart. The "Delivery and
  checkpoints" guide explains the checkpoint modes.
  """

  @doc """
  Returns the position the sink stored with its last write, or `nil` before the first one.

  Called once at start in sink-owned mode (no `:checkpoint_store`); the pipeline resumes
  from the returned position. An `{:error, reason}` refuses the start rather than resume
  from a guessed position.
  """
  @callback checkpoint() :: {:ok, Capstan.Position.t() | nil} | {:error, term()}

  @doc """
  Receives one committed transaction.

  Return `{:ok, txn.position}` once the transaction is durably applied. In sink-owned mode,
  store `txn.position.gtid_set` in the same atomic write as the data. Return a value-free
  `{:error, reason}` to halt without advancing the checkpoint.
  """
  @callback handle_transaction(Capstan.Transaction.t()) ::
              {:ok, Capstan.Position.t()} | {:error, term()}

  @doc """
  Receives one DDL statement and the position that includes it.

  Use the change's `objects` and `row_effects` to decide whether data you keep needs
  reconciling. Return `:ok` once the change is applied or accepted, or a value-free
  `{:error, reason}` for an impact you cannot handle; the pipeline then halts before the
  statement is checkpointed.
  """
  @callback handle_schema_change(Capstan.SchemaChange.t(), Capstan.Position.t()) ::
              :ok | {:error, term()}

  @doc """
  Receives one chunk of an initial snapshot.

  `changes` is a list of `Capstan.Change` structs with `op: :snapshot`, `record` set to the
  full row and `old_record` set to `nil`. Values use the same terms as streamed records. A
  chunk is not a transaction and carries no GTID; `meta` identifies the table, the chunk and
  whether it is the table's last.

  Apply every row as an upsert keyed on the primary key: a streamed change can supersede a
  snapshot row, and after a crash the last chunk can arrive again. Return `:ok`, or a
  value-free `{:error, reason}` to halt.
  """
  @callback handle_snapshot([Capstan.Change.t()], Capstan.Snapshot.Meta.t()) ::
              :ok | {:error, term()}

  @doc """
  Receives one batch of transactions when `batch: [mode: :sink_owned]` is configured.

  `transactions` is a list of `Capstan.Transaction` structs in commit order, and
  `position` includes all of them. Write the transactions and the position in one atomic
  write and return `{:ok, position}`, or a value-free `{:error, reason}` to halt before the
  checkpoint moves; the batch is delivered again after a restart.
  """
  @callback handle_batch([term()], Capstan.Position.t()) ::
              {:ok, Capstan.Position.t()} | {:error, term()}

  @optional_callbacks checkpoint: 0,
                      handle_transaction: 1,
                      handle_schema_change: 2,
                      handle_snapshot: 2,
                      handle_batch: 2
end

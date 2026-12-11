defmodule Capstan.CheckpointStore do
  @moduledoc """
  The behavior for a store that keeps a pipeline's checkpoint, the GTID set of every
  transaction capstan has processed.

  Configure one with `checkpoint_store: [module: MyStore, options: [...]]`. Capstan
  starts it as a child with `MyStore.start_link(options)` and passes the returned pid to
  `c:read/1` and `c:write/2`. The store keeps exactly one value per pipeline: the GTID set
  string. Binlog file and offset are never stored.

  | Function | Returns |
  | --- | --- |
  | `start_link(options)` | `{:ok, pid}`; called once per pipeline start |
  | `c:read/1` | `{:ok, gtid_set}`, `{:ok, nil}` before the first write, or `{:error, reason}` |
  | `c:write/2` | `:ok` once the set is durable, or `{:error, reason}` |

  Write idempotently: writing the same set twice must equal writing it once. The checkpoint
  records every processed transaction, delivered or filtered (ADR-0003), so it can move
  past transactions your sink never received.

  A failed write is retried up to `default_max_retries/0` times, then the pipeline halts
  with `:checkpoint_write_failed`. `Capstan.CheckpointStore.InMemory` keeps the set only
  for the life of its process; use it for tests and demos, never in production. The
  "Write an idempotent sink" guide has a database-backed store.
  """

  alias Capstan.Position

  @typedoc "A per-pipeline store handle (e.g. the pid/name of a store process)."
  @type store :: term()

  @doc """
  Read the durable checkpoint for this pipeline: `{:ok, gtid_set | nil}` (`nil` =
  never written) or a value-free error.
  """
  @callback read(store()) :: {:ok, String.t() | nil} | {:error, term()}

  @doc """
  Durably persist `gtid_set` for this pipeline. Idempotent: writing the same value
  again changes nothing. Returns `:ok` or a value-free error.
  """
  @callback write(store(), gtid_set :: String.t()) :: :ok | {:error, term()}

  @default_max_retries 5

  @doc "Default `max_retries` for a checkpoint-store fault when none is configured."
  @spec default_max_retries() :: non_neg_integer()
  def default_max_retries, do: @default_max_retries

  @doc """
  The shared retry decision: `:retry` while `attempt < max_retries`, else `:halt`.

  `attempt` is the count of retries already made (`0` on the first fault). With
  `max_retries` set to `0` the result is always `:halt`.
  """
  @spec retry_decision(non_neg_integer(), non_neg_integer()) :: :retry | :halt
  def retry_decision(attempt, max_retries) when attempt < max_retries, do: :retry
  def retry_decision(_attempt, _max_retries), do: :halt

  @doc """
  True when a store-fault reason is PERMANENT (retrying cannot fix it) and must halt
  immediately without spending the retry budget.

  `:config_invalid`, a malformed store configuration, is permanent. Every other
  reason is transient at the value-free boundary (a momentary blip and a wrong-host
  misconfig are indistinguishable here), so it is retried, then halted.
  """
  @spec permanent_reason?(atom()) :: boolean()
  def permanent_reason?(:config_invalid), do: true
  def permanent_reason?(_transient), do: false

  @doc """
  Read the checkpoint as a `Capstan.Position` (or `nil`), applying the persist boundary.

  Restores `file`/`pos` as `nil` via `Capstan.Position.from_persisted/1`. `impl` is the
  callback module; `store` is its handle.
  """
  @spec read_position(module(), store()) :: {:ok, Position.t() | nil} | {:error, term()}
  def read_position(impl, store) when is_atom(impl) do
    case impl.read(store) do
      {:ok, nil} -> {:ok, nil}
      {:ok, gtid_set} when is_binary(gtid_set) -> {:ok, Position.from_persisted(gtid_set)}
      {:error, _} = error -> error
    end
  end

  @doc """
  Persist `position`'s `gtid_set` alone, applying the persist boundary.

  `file`/`pos` are dropped by `Capstan.Position.to_persisted/1` before the write, so
  they never reach the store. `impl` is the callback module; `store` is its handle.
  """
  @spec write_position(module(), store(), Position.t()) :: :ok | {:error, term()}
  def write_position(impl, store, %Position{} = position) when is_atom(impl) do
    impl.write(store, Position.to_persisted(position))
  end

  defmodule InMemory do
    @moduledoc """
    A `Capstan.CheckpointStore` that keeps the checkpoint in an `Agent`, for tests and demos.

    The checkpoint lasts only as long as the process: a restart loses it and the next
    start replays from the beginning of the retained binlog. Never use it in production.
    """
    @behaviour Capstan.CheckpointStore

    @doc "Start a fresh store (the checkpoint begins `nil`)."
    @spec start_link(keyword()) :: Agent.on_start()
    def start_link(opts \\ []) do
      Agent.start_link(fn -> nil end, opts)
    end

    @impl Capstan.CheckpointStore
    @spec read(Agent.agent()) :: {:ok, String.t() | nil}
    def read(store) do
      {:ok, Agent.get(store, & &1)}
    end

    @impl Capstan.CheckpointStore
    @spec write(Agent.agent(), String.t()) :: :ok
    def write(store, gtid_set) when is_binary(gtid_set) do
      Agent.update(store, fn _current -> gtid_set end)
    end
  end
end

defmodule Capstan.SnapshotStore do
  @moduledoc """
  The behavior for a store that keeps an initial snapshot's progress, so a restart resumes
  the backfill where it stopped.

  Configure one in the snapshot block, `snapshot: [store: [module: MyStore, options: [...]],
  ...]`. Capstan starts it with `MyStore.start_link(options)` and passes the returned pid to
  `c:read/1` and `c:write/2`. The store keeps one value per pipeline, a
  `Capstan.Snapshot.State` struct; store it whole, for example with
  `:erlang.term_to_binary/1`, and read it back with `:erlang.binary_to_term(bin, [:safe])`.

  | Function | Returns |
  | --- | --- |
  | `start_link(options)` | `{:ok, pid}`; called once per pipeline start |
  | `c:read/1` | `{:ok, state}`, `{:ok, nil}` before the first write, or `{:error, reason}` |
  | `c:write/2` | `:ok` once the state is durable, or `{:error, reason}` |

  Return `{:error, reason}` when a read fails; never `{:ok, nil}`, which restarts the
  backfill from the first row. The state is not a replication position and carries no GTID;
  the checkpoint stays the only position (ADR-0001).

  The state holds user data: each table's cursor is a primary key value. Never log it or
  attach it to telemetry; persist it to the store and nowhere else.

  `Capstan.SnapshotStore.InMemory` keeps the state only for the life of its process; use it
  for tests and demos, never in production. The "Backfill existing rows" guide has a
  database-backed store.
  """

  alias Capstan.Snapshot.State

  @typedoc "A per-pipeline store handle (e.g. the pid/name of a store process)."
  @type store :: term()

  @doc """
  Read the durable snapshot state for this pipeline: `{:ok, %State{} | nil}` (`nil` = never
  written) or a value-free error.
  """
  @callback read(store()) :: {:ok, State.t() | nil} | {:error, term()}

  @doc """
  Durably persist the whole `%State{}` for this pipeline. Idempotent: writing the same
  value again changes nothing. Returns `:ok` or a value-free error. Never log the argument
  or attach it to telemetry.
  """
  @callback write(store(), State.t()) :: :ok | {:error, term()}

  @doc """
  Read the snapshot state through `impl`, propagating a fault fail-closed.

  Never collapses `{:error, _}` to `{:ok, nil}`: a faulted store must not read as
  "never snapshotted". `impl` is the callback module; `store` its handle.
  """
  @spec read(module(), store()) :: {:ok, State.t() | nil} | {:error, term()}
  def read(impl, store) when is_atom(impl) do
    case impl.read(store) do
      {:ok, nil} -> {:ok, nil}
      {:ok, %State{} = state} -> {:ok, state}
      {:error, _} = error -> error
    end
  end

  @doc """
  Persist the snapshot state through `impl`. `impl` is the callback module; `store` its handle.
  """
  @spec write(module(), store(), State.t()) :: :ok | {:error, term()}
  def write(impl, store, %State{} = state) when is_atom(impl) do
    impl.write(store, state)
  end

  defmodule InMemory do
    @moduledoc """
    A `Capstan.SnapshotStore` that keeps the snapshot state in an `Agent`, for tests and demos.

    The state lasts only as long as the process: a restart loses it and the backfill starts
    over. Never use it in production.
    """
    @behaviour Capstan.SnapshotStore

    @doc "Start a fresh store (the snapshot state begins `nil`)."
    @spec start_link(keyword()) :: Agent.on_start()
    def start_link(opts \\ []) do
      Agent.start_link(fn -> nil end, opts)
    end

    @impl Capstan.SnapshotStore
    @spec read(Agent.agent()) :: {:ok, Capstan.Snapshot.State.t() | nil}
    def read(store) do
      {:ok, Agent.get(store, & &1)}
    end

    @impl Capstan.SnapshotStore
    @spec write(Agent.agent(), Capstan.Snapshot.State.t()) :: :ok
    def write(store, %Capstan.Snapshot.State{} = state) do
      Agent.update(store, fn _current -> state end)
    end
  end
end

# Backfill existing rows

This guide adds an initial snapshot to a pipeline, so the sink receives the rows already in the
tables before it receives later changes. It covers the sink callback and a durable snapshot store.
[Initial snapshot](../topics/snapshots/initial-snapshot.md) explains how the backfill works.

## 1. Handle snapshot chunks in the sink

```elixir
@impl Capstan.Sink
def handle_snapshot(changes, %Capstan.Snapshot.Meta{} = meta) do
  rows = for %Capstan.Change{op: :snapshot, record: row} <- changes, do: order_row(row)

  Repo.insert_all("orders", rows,
    on_conflict: {:replace_all_except, [:id]},
    conflict_target: :id
  )

  if meta.final_chunk?, do: MyApp.Readiness.table_loaded(meta.schema, meta.table)
  :ok
end
```

Write snapshot rows as upserts by primary key; see [Initial snapshot](../topics/snapshots/initial-snapshot.md)
for why. `changes` is a list, and its values are the same terms streamed rows use.

## 2. Store snapshot progress durably

A snapshot store keeps one `Capstan.Snapshot.State` per pipeline. The state holds key values from
your rows, so store it as a binary and never log it.

```elixir
defmodule MyApp.SnapshotStore do
  @behaviour Capstan.SnapshotStore

  alias MyApp.Repo

  def start_link(opts), do: Agent.start_link(fn -> Keyword.fetch!(opts, :pipeline) end)

  @impl true
  def read(store) do
    pipeline = Agent.get(store, & &1)

    case Repo.query("SELECT state FROM capstan_snapshots WHERE pipeline = $1", [pipeline]) do
      {:ok, %{rows: [[state]]}} -> {:ok, :erlang.binary_to_term(state, [:safe])}
      {:ok, %{rows: []}} -> {:ok, nil}
      {:error, _} -> {:error, :snapshot_read_failed}
    end
  end

  @impl true
  def write(store, %Capstan.Snapshot.State{} = state) do
    pipeline = Agent.get(store, & &1)

    sql = """
    INSERT INTO capstan_snapshots (pipeline, state) VALUES ($1, $2)
    ON CONFLICT (pipeline) DO UPDATE SET state = EXCLUDED.state
    """

    case Repo.query(sql, [pipeline, :erlang.term_to_binary(state)]) do
      {:ok, _} -> :ok
      {:error, _} -> {:error, :snapshot_write_failed}
    end
  end
end
```

`Capstan.SnapshotStore.InMemory` works for tests; it forgets progress when its process stops.

## 3. Add the snapshot block

```elixir
Capstan.start_link(
  connection: connection,
  server_id: 4242,
  sink: MyApp.OrdersSink,
  checkpoint_store: [module: MyApp.CheckpointStore, options: [pipeline: "orders"]],
  tables: [{"shop", "orders"}],
  snapshot: [
    tables: [{"shop", "orders"}],
    store: [module: MyApp.SnapshotStore, options: [pipeline: "orders"]],
    chunk_size: 4096
  ]
)
```

Start with an empty checkpoint store: capstan seeds it with the position the backfill starts from.
Grant the source account `LOCK TABLES`.

## 4. Restart freely

Stopping the pipeline mid-backfill is safe. On the next start each table resumes after its last
delivered key. Once every table is done, the stored state is `:complete` and later starts skip the
backfill.

To backfill again, or to change the snapshot table set, delete the pipeline's row in
`capstan_snapshots` before starting.

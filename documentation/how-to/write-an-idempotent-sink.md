# Write an idempotent sink

This guide builds a sink that applies row changes to your own database so that a repeated delivery
changes nothing, plus a durable checkpoint store for it. Follow it when you run capstan in the
default library-owned checkpoint mode, where a crash can deliver a transaction twice.

The examples use Ecto with PostgreSQL, but any database with upserts and transactions works.

## 1. Apply each change by primary key

Write inserts and updates as upserts, and deletes as deletes by key. Applying the same change twice
then leaves the same row.

```elixir
defmodule MyApp.OrdersSink do
  @behaviour Capstan.Sink

  import Ecto.Query
  alias MyApp.Repo

  @impl true
  def handle_transaction(%Capstan.Transaction{} = txn) do
    case Repo.transaction(fn -> Enum.each(txn.changes, &apply_change/1) end) do
      {:ok, _} -> {:ok, txn.position}
      {:error, _} -> {:error, :orders_write_failed}
    end
  end

  @impl true
  def handle_schema_change(%Capstan.SchemaChange{}, _position), do: :ok

  defp apply_change(%Capstan.Change{op: op, record: row}) when op in [:insert, :update] do
    Repo.insert_all("orders", [order_row(row)],
      on_conflict: {:replace_all_except, [:id]},
      conflict_target: :id
    )
  end

  defp apply_change(%Capstan.Change{op: :delete, old_record: %{"id" => id}}) do
    Repo.delete_all(from(o in "orders", where: o.id == ^id))
  end

  defp order_row(%{"id" => id, "amount" => amount, "status" => status}),
    do: %{id: id, amount: amount, status: status}
end
```

`txn.changes` is enumerated once. Values are already typed: `amount` from a `DECIMAL` column is a
`Decimal`, `id` from an `INT` is an integer. When a write fails, return a value-free
`{:error, reason}` (or let it raise). Either way capstan halts without moving the checkpoint and
delivers the transaction again after a restart.

Replace the `handle_schema_change/2` above with real handling if the sink mirrors structure; see
[Schema changes](../topics/delivery/schema-changes.md).

## 2. Store the checkpoint durably

A checkpoint store keeps one string, the processed GTID set. capstan starts it with
`start_link(options)` and calls `read/1` and `write/2` with the pid it returns.

```elixir
defmodule MyApp.CheckpointStore do
  @behaviour Capstan.CheckpointStore

  alias MyApp.Repo

  def start_link(opts), do: Agent.start_link(fn -> Keyword.fetch!(opts, :pipeline) end)

  @impl true
  def read(store) do
    pipeline = Agent.get(store, & &1)

    case Repo.query("SELECT gtid_set FROM capstan_checkpoints WHERE pipeline = $1", [pipeline]) do
      {:ok, %{rows: [[gtid_set]]}} -> {:ok, gtid_set}
      {:ok, %{rows: []}} -> {:ok, nil}
      {:error, _} -> {:error, :checkpoint_read_failed}
    end
  end

  @impl true
  def write(store, gtid_set) do
    pipeline = Agent.get(store, & &1)

    sql = """
    INSERT INTO capstan_checkpoints (pipeline, gtid_set) VALUES ($1, $2)
    ON CONFLICT (pipeline) DO UPDATE SET gtid_set = EXCLUDED.gtid_set
    """

    case Repo.query(sql, [pipeline, gtid_set]) do
      {:ok, _} -> :ok
      {:error, _} -> {:error, :checkpoint_write_failed}
    end
  end
end
```

Return value-free error reasons, as above, rather than the database error: the reason ends up in a
halt and in telemetry. `read/1` returns `{:ok, nil}` when nothing is stored yet.

## 3. Start the pipeline

```elixir
children = [
  MyApp.Repo,
  {Capstan,
   connection: [
     host: "replica.internal",
     port: 3306,
     username: "capstan",
     password: System.fetch_env!("CAPSTAN_PASSWORD"),
     ssl_opts: [cacertfile: "/etc/myapp/mysql-ca.pem"]
   ],
   server_id: 4242,
   sink: MyApp.OrdersSink,
   checkpoint_store: [module: MyApp.CheckpointStore, options: [pipeline: "orders"]],
   tables: [{"shop", "orders"}]}
]

Supervisor.start_link(children, strategy: :one_for_one)
```

Before the first start, decide where history begins; see [Start from now](start-from-now.md).

## Remove the duplicate window entirely

To make delivery effectively once, write the GTID set in the same database transaction as the rows
and let the sink own the checkpoint. Leave out `checkpoint_store:`, implement `checkpoint/0`, and
write the position inside `handle_transaction/1`:

```elixir
@impl true
def handle_transaction(%Capstan.Transaction{} = txn) do
  result =
    Repo.transaction(fn ->
      Enum.each(txn.changes, &apply_change/1)
      save_gtid_set("orders", txn.position.gtid_set)
    end)

  case result do
    {:ok, _} -> {:ok, txn.position}
    {:error, _} -> {:error, :orders_write_failed}
  end
end

@impl true
def checkpoint do
  case load_gtid_set("orders") do
    nil -> {:ok, nil}
    gtid_set -> {:ok, Capstan.Position.from_persisted(gtid_set)}
  end
end
```

`save_gtid_set/2` and `load_gtid_set/1` are the same queries as the store above. See
[Delivery and checkpoints](../topics/delivery/delivery-and-checkpoints.md) for how the two modes
compare.

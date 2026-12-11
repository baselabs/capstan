# Batch deliveries

This guide configures batching for a high-volume consumer, such as a warehouse load, that wants one
write per group of transactions instead of one per transaction. It assumes you have read
[Delivery and checkpoints](../topics/delivery/delivery-and-checkpoints.md).

## Batch only the checkpoint writes

Keep per-transaction delivery and write the checkpoint once per batch:

```elixir
Capstan.start_link(
  connection: connection,
  server_id: 4321,
  sink: MyApp.OrdersSink,
  checkpoint_store: [module: MyApp.CheckpointStore, options: [pipeline: "warehouse"]],
  tables: [{"shop", "orders"}],
  batch: [max_transactions: 200, flush_ms: 500]
)
```

The sink is unchanged. A crash can now deliver up to one batch again instead of one transaction, so
the sink must be idempotent; see [Write an idempotent sink](write-an-idempotent-sink.md).

## Deliver whole batches

With `mode: :sink_owned`, capstan calls `handle_batch/2` once per batch instead of
`handle_transaction/1`:

```elixir
Capstan.start_link(
  connection: connection,
  server_id: 4321,
  sink: MyApp.WarehouseSink,
  checkpoint_store: [module: MyApp.CheckpointStore, options: [pipeline: "warehouse"]],
  tables: [{"shop", "orders"}],
  batch: [max_transactions: 200, flush_ms: 500, mode: :sink_owned]
)
```

```elixir
@impl Capstan.Sink
def handle_batch(transactions, %Capstan.Position{} = position) do
  result =
    Repo.transaction(fn ->
      Enum.each(transactions, fn txn -> Enum.each(txn.changes, &apply_change/1) end)
      save_gtid_set("warehouse", position.gtid_set)
    end)

  case result do
    {:ok, _} -> {:ok, position}
    {:error, _} -> {:error, :warehouse_write_failed}
  end
end
```

`transactions` is a list of `Capstan.Transaction` structs in commit order; `position` covers all of
them. Write the rows and the position in one database transaction. An error halts the pipeline
before the checkpoint moves, and the batch is delivered again after a restart.

The sink still needs `handle_transaction/1` (capstan checks for it at start) and
`handle_schema_change/2`. A schema change closes the open batch first, so it never lands inside one.

## Choosing the numbers

`max_transactions` bounds how many transactions can repeat after a crash. `flush_ms` bounds how long
a quiet source holds a partial batch before its checkpoint is written. Both default to `1000` and
`500` when `batch:` is given without them.

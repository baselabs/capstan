# Stream XA transactions

This guide configures a pipeline for a source whose applications use XA (two-phase) transactions.
Without it, the first `XA PREPARE` halts the pipeline.

## The default: refuse

A prepared XA transaction can still roll back, so its rows must never be delivered as committed. With
the default `xa: :refuse`, capstan halts `:unsupported_transaction_shape` at the first prepare and
discards the rows it buffered. One-phase commits (`XA COMMIT ... ONE PHASE`) are ordinary commits and
are delivered under either setting.

## Track prepares until they resolve

```elixir
Capstan.start_link(
  connection: connection,
  server_id: 4242,
  sink: MyApp.OrdersSink,
  checkpoint_store: [module: MyApp.CheckpointStore, options: [pipeline: "orders"]],
  xa: :track,
  max_prepared_transactions: 10_000
)
```

With `xa: :track`, capstan holds each prepared transaction's rows in memory until its outcome
arrives:

- `XA COMMIT` delivers the rows once, as one transaction.
- `XA ROLLBACK` delivers nothing.

Either way the prepare and its outcome enter the checkpoint in the same write, so a crash between
them cannot lose the outcome. A prepare left over from before the pipeline started is found with
`XA RECOVER` at every connect and resolves without rows.

## Grant the privilege

`XA RECOVER` needs `XA_RECOVER_ADMIN` on the source account:

```sql
GRANT XA_RECOVER_ADMIN ON *.* TO 'capstan'@'%';
```

## Bound the memory

`max_prepared_transactions` (default `10_000`, a positive integer) caps how many prepared
transactions capstan holds at once. Exceeding it halts `:xa_prepared_pool_exhausted`; capstan never
drops a waiting prepare to make room. The XA identifiers themselves are application data and never
appear in logs, errors or telemetry.

The other XA halts are listed in [Halts and errors](../topics/operations/halts.md).

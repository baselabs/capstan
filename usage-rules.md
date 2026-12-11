# Rules for working with capstan

capstan streams committed MySQL row changes from the binary log to a sink module in your
supervision tree. These rules are for developers and coding agents writing a sink, a checkpoint
store or a pipeline configuration. The guides under `documentation/` explain each topic in full,
and `docs/adr/` records why the design is the way it is.

## Configuring a pipeline

- Pass every setting to `Capstan.start_link/1` or the `{Capstan, opts}` child spec. capstan has
  no application environment and no global state.
- Always set `connection: [port: ...]`. The port has no default; leaving it out returns
  `{:error, :config_invalid}`.
- Give every pipeline a `server_id` that no other replica in the topology uses. A missing one
  returns `:server_id_required`; a duplicate halts `:server_id_conflict` at runtime.
- Spell option keys exactly. An unknown key at the top level, in `connection:`, in `snapshot:`
  or in a store block returns `:unknown_option`; it is never ignored.
- Treat `{:ok, pid}` as "configuration accepted", not "connected". Connection and server
  failures arrive later as halts.
- Keep `stream_timeout_ms` greater than `heartbeat_period_ms`, or the start returns
  `:invalid_liveness_config`. Both must be positive integers below 2^32 milliseconds.
- Use `tables: [{"schema", "table"}, ...]` to deliver only some tables. Filtered transactions
  are still checkpointed. The default, `:all`, delivers every table.
- Expect peak memory to grow with the largest single transaction on the source, because a
  transaction is held whole until the sink returns. A snapshot adds one chunk.

```elixir
# Correct
Capstan.start_link(
  connection: [
    host: "replica.internal",
    port: 3306,
    username: "capstan",
    password: System.fetch_env!("CAPSTAN_PASSWORD"),
    database: "orders",
    ssl_opts: [cacertfile: "/etc/ssl/mysql-ca.pem"]
  ],
  server_id: 1001,
  sink: MyApp.OrdersSink,
  checkpoint_store: [module: MyApp.CheckpointStore, options: []]
)

# Incorrect: no port, no TLS verification choice, no server_id
Capstan.start_link(connection: [host: "replica.internal"], sink: MyApp.OrdersSink)
```

Every option, its type and its default are in the `Capstan.start_link/1` docs.

## TLS

- TLS is on by default. Make an explicit verification choice, or the start returns
  `:tls_verification_unspecified`.
- Verify the server: pass `cacertfile:` or `cacerts:` in `ssl_opts`.
- For MySQL's auto-generated self-signed certificate, which has no matching hostname, also pass
  `server_name_indication: :disable`. The chain is still verified.
- Pass `verify: :verify_none` only when you accept an unauthenticated server, and
  `ssl: false` only on a trusted network.

```elixir
# Correct: chain verified, hostname check off for a self-signed server certificate
ssl_opts: [cacertfile: "/etc/ssl/mysql-ca.pem", server_name_indication: :disable]

# Incorrect: TLS on with no verification choice
ssl_opts: []
```

The [Connect over TLS](documentation/how-to/connect-over-tls.md) guide covers each case.

## Writing a sink

- Implement `Capstan.Sink`. `handle_transaction/1` and `handle_schema_change/2` are always
  required; `handle_snapshot/2`, `handle_batch/2` and `checkpoint/0` are required by the modes
  that use them. A missing callback returns `:sink_missing_<callback>` from `start_link`.
- Enumerate `txn.changes` exactly once. It is typed `Enumerable.t()`, not a list. Never call
  `length/1` or `Enum.count/1` on it, and never enumerate it twice.
- Return `{:ok, txn.position}` only after the transaction is durable.
- Return a value-free `{:error, reason}` to stop. The pipeline halts before the checkpoint
  moves, and the same transaction is delivered again after a restart.
- Make the sink idempotent. Delivery is at least once: after a crash, transactions after the
  last checkpoint are delivered again.

```elixir
# Correct: one pass
Enum.each(txn.changes, &apply_change/1)

# Incorrect: two passes over a single-pass enumerable
if length(txn.changes) > 0, do: Enum.each(txn.changes, &apply_change/1)
```

## Deduplicating

- Test whether a transaction is applied with `Capstan.Gtid.member?/2`. Never compare GTID
  numbers: a GTID set can have gaps after a failover, a purge or with several sources.

```elixir
# Correct
[uuid, gno] = String.split(txn.gtid, ":")
Capstan.Gtid.member?(Capstan.Gtid.parse(applied_set), {uuid, String.to_integer(gno)})

# Incorrect
String.to_integer(gno) <= last_applied_gno
```

- Treat the checkpoint as the set of processed transactions, delivered or filtered by
  `tables:`. It is not a log of what your sink received.

## Column values

- Match on the terms listed in `Capstan.Change`. Snapshot rows and streamed rows use the same
  terms for the same stored value.
- Handle `:zero_date` and `:zero_datetime`. MySQL zero dates are not Elixir dates.
- Expect `BINARY(n)` values to keep their trailing NUL padding.
- Use column names as strings. Never convert them to atoms.
- Expect a halt with `{:unsupported_column_type, detail}` for a type or value capstan cannot
  represent, such as pre-5.6 temporal columns or a JSON number that would lose digits.

```elixir
# Correct
defp to_db(:zero_date), do: nil
defp to_db(%Date{} = date), do: date

# Incorrect: assumes every DATE value is a Date
defp to_db(date), do: Date.to_iso8601(date)
```

## Schema changes

- Read `objects` and `row_effects` on every `Capstan.SchemaChange` before returning `:ok`.
- Treat `kind: :unknown` and `objects: :unknown` as an unknown impact. If you mirror tables,
  return `{:error, reason}` for an impact you cannot handle; capstan halts before the statement
  is checkpointed.
- Treat `row_effects` (`:remove`, `:replace`, `:move`, `:rewrite`) as changes to rows that
  arrive without row events.
- Expect `kind: :other` only for account and role DDL.

```elixir
# Correct
def handle_schema_change(%Capstan.SchemaChange{objects: :unknown}, _position),
  do: {:error, :schema_change_unresolved}

# Incorrect: acknowledges every statement without looking at it
def handle_schema_change(_change, _position), do: :ok
```

The [Schema changes](documentation/topics/delivery/schema-changes.md) guide lists every kind.

## Checkpoints

- Choose the mode by configuration. With `checkpoint_store:` capstan stores the position
  (library-owned); without it the sink stores it and must implement `checkpoint/0`
  (sink-owned). Implementing `checkpoint/0` alone does not switch modes.
- In library-owned mode, implement `start_link/1`, `read/1` and `write/2` from
  `Capstan.CheckpointStore`. Store one value per pipeline, the GTID set string; make `write/2`
  durable and idempotent; return `{:ok, nil}` from `read/1` only before the first write.
- In sink-owned mode, write the data and `txn.position.gtid_set` in one atomic write, and
  return the stored position from `checkpoint/0`. This mode delivers each transaction once.
- Never use `Capstan.CheckpointStore.InMemory` or `Capstan.SnapshotStore.InMemory` in
  production; a restart loses their contents.
- Expect a store fault to be retried five times and then halt
  `{:checkpoint_read_failed, reason}` or `{:checkpoint_write_failed, reason}`. A
  `:config_invalid` fault halts at once. This budget is separate from `max_command_retries`.

```elixir
# Correct: sink-owned, data and position in one transaction
Repo.transaction(fn ->
  write_rows(txn.changes)
  Repo.insert!(%Checkpoint{pipeline: "orders", gtid_set: txn.position.gtid_set},
    on_conflict: :replace_all, conflict_target: :pipeline)
end)

# Incorrect: position written separately; a crash between the writes loses or repeats data
write_rows(txn.changes)
Repo.insert!(%Checkpoint{pipeline: "orders", gtid_set: txn.position.gtid_set})
```

See [Delivery and checkpoints](documentation/topics/delivery/delivery-and-checkpoints.md).

## Start positions

- Leave `start_position` at `:checkpoint` for a pipeline that restarts. It resumes from the
  stored checkpoint.
- Know what a first start does: an empty checkpoint asks for the whole retained binlog. If the
  server has purged any of it, the pipeline halts `:data_gap`.
- To start from now, seed the store once with `SELECT @@global.gtid_executed` before the first
  start.
- Never keep `start_position: :current` or a fixed `%Capstan.Position{}` in a restarting
  configuration. Both override the stored checkpoint on every start, so a restart skips what
  was committed while the pipeline was down.

```elixir
# Correct: seed once, then start with the default
:ok = MyApp.CheckpointStore.write(store, gtid_executed)

# Incorrect in a supervised, restarting pipeline
start_position: :current
```

See [Start from now](documentation/how-to/start-from-now.md).

## Batching

- Add `batch: [max_transactions: n, flush_ms: ms]` to write the checkpoint once per batch.
  Delivery stays per transaction; after a crash, up to one batch is delivered again.
- Use `batch: [mode: :sink_owned]` only with a sink that implements `handle_batch/2` and stores
  the batch and its position in one atomic write.
- Expect a batch to close early before a schema change, during an initial snapshot and on a
  halt.

## XA transactions

- Leave `xa: :refuse` (the default) unless the source runs two-phase XA. Under it, a prepared
  XA transaction halts `:unsupported_transaction_shape`. A one-phase `XA COMMIT ... ONE PHASE`
  is delivered in both modes.
- With `xa: :track`, grant `XA_RECOVER_ADMIN` and size `max_prepared_transactions` (default
  10_000) for the most transactions prepared at once; exceeding it halts
  `:xa_prepared_pool_exhausted`.
- Expect a tracked transaction to be delivered once at `XA COMMIT` and not at all at
  `XA ROLLBACK`.

See [Stream XA transactions](documentation/how-to/stream-xa-transactions.md).

## Initial snapshot

- Add a `snapshot:` block only with a library-owned `checkpoint_store:` and a durable
  `snapshot: [store: ...]` that implements `Capstan.SnapshotStore`.
- Implement `handle_snapshot/2` and apply every row as an upsert keyed on the primary key. A
  streamed change can supersede a snapshot row, and after a crash the last chunk can arrive
  again.
- Store the `Capstan.Snapshot.State` whole and unchanged. It holds primary key values; never
  log it.
- Give every snapshot table a primary key, or a unique key on `NOT NULL` columns, made of
  integer, `CHAR`, `VARCHAR`, `BINARY` or `VARBINARY` columns. Other key types return
  `:snapshot_pk_unsupported_type`.
- Grant `SELECT` and `LOCK TABLES` on snapshot tables.
- List only captured tables in `snapshot: [tables: ...]`; another table returns
  `:snapshot_table_not_captured`. Leaving it out snapshots every captured table; with
  `tables: :all` that means every base table outside the system schemas.
- Never change `snapshot: [tables: ...]` after a backfill has started; it halts
  `:snapshot_config_drifted`. Delete the stored snapshot state to backfill a different set.
- Expect one chunk with `final_chunk?: true` per table, even for an empty table.

```elixir
# Correct
def handle_snapshot(changes, _meta) do
  rows = Enum.map(changes, & &1.record)
  Repo.insert_all("orders", rows, on_conflict: :replace_all, conflict_target: :id)
  :ok
end

# Incorrect: a plain insert fails or duplicates on a repeated chunk
def handle_snapshot(changes, _meta) do
  Repo.insert_all("orders", Enum.map(changes, & &1.record))
  :ok
end
```

See [Initial snapshot](documentation/topics/snapshots/initial-snapshot.md).

## Source server

- Configure the source with `binlog_format=ROW`, `binlog_row_image=FULL`,
  `binlog_row_metadata=FULL`, an empty `binlog_row_value_options`, `gtid_mode=ON` and the
  binary log enabled. capstan checks all six at every connect and halts with a distinct reason.
- Grant the account `REPLICATION SLAVE`, `REPLICATION CLIENT` and `SELECT`; add
  `LOCK TABLES` for snapshots and `XA_RECOVER_ADMIN` for `xa: :track`.
- Use `caching_sha2_password`. Add `:mysql_native_password` to `auth_plugins` only for an
  account that still uses it; capstan logs a warning when it does.
- Set `enforce_gtid_consistency=ON` as `gtid_mode=ON` requires; capstan does not check it.
- Leave `binlog_transaction_compression` as it is. capstan decodes compressed transactions;
  one over 1 GiB halts `:payload_too_large`.
- Run the [preflight script](https://github.com/baselabs/capstan/blob/main/scripts/capstan-preflight.sql) against a source before the first connect.
- On Aurora MySQL, set `max_command_retries: 120` and `reconnect_backoff: 5_000` so the
  pipeline rides out a failover.

See [Compatibility](documentation/topics/source/compatibility.md) and
[Stream from Aurora MySQL](documentation/how-to/stream-from-aurora-mysql.md).

## Halts

- Never restart a halted pipeline blindly. A halt means continuing could lose or corrupt data;
  read the reason first.
- Observe halts through the `[:capstan, :connection, :halt]`, `[:capstan, :assembler, :halt]`
  and `[:capstan, :snapshot, :halt]` telemetry events. The supervisor stays up with no
  children; the halted processes exit `{:shutdown, {:halt, reason}}`.
- Never put row values, statement text or credentials in an error reason. capstan's own
  reasons, logs and telemetry carry none.

[Halts and errors](documentation/topics/operations/halts.md) lists every reason with its cause
and next action.

## Telemetry

- Attach to the events in [Telemetry](documentation/topics/operations/telemetry.md). Metadata
  and measurements are allowlisted and never carry row values.
- Use `commit_ts` on `Capstan.Transaction` to compute replication lag in your sink.

# Telemetry

This page lists every [`:telemetry`](https://hexdocs.pm/telemetry/) event capstan emits, with its
measurements and metadata, and shows how to attach handlers. Use it to wire a pipeline into your
metrics and alerting.

No row value, statement text or password appears in any event. capstan checks every measurement and
metadata key against a fixed allowlist at runtime and raises instead of emitting anything else.
Measurements are non-negative numbers.

## Events

| Event | Measurements | Metadata |
| --- | --- | --- |
| `[:capstan, :connection, :established]` | `establish_ms` | `server_version`, `tls` |
| `[:capstan, :connection, :stream_timeout]` | none | `reason` |
| `[:capstan, :connection, :halt]` | none | `reason` |
| `[:capstan, :transaction, :committed]` | `change_count`, `sink_ms` | `gtid` |
| `[:capstan, :transaction, :filtered]` | none | `gtid` |
| `[:capstan, :transaction, :skipped]` | none | `gtid`, `reason` |
| `[:capstan, :schema_change, :received]` | none | `schema`, `table`, `kind`, `objects` |
| `[:capstan, :assembler, :halt]` | none | `reason` |
| `[:capstan, :snapshot, :started]` | `table_count` | none |
| `[:capstan, :snapshot, :chunk_completed]` | `row_count`, `chunk_seq` | `schema`, `table` |
| `[:capstan, :snapshot, :completed]` | `table_count` | none |
| `[:capstan, :snapshot, :halt]` | none | `reason` |

### Connection

`[:capstan, :connection, :established]` fires each time a connection finishes authentication, the
server checks and the start of the binlog dump, including after a reconnect. `establish_ms` is the
time from the start of the connection attempt. `server_version` is the server's version string, such
as `"8.0.46"`, and `tls` is `true` or `false`.

`[:capstan, :connection, :stream_timeout]` fires when no event or heartbeat arrived within
`stream_timeout_ms`. capstan then reconnects; this is a recovery, not a halt. `reason` is
`:stream_stalled`.

`[:capstan, :connection, :halt]` fires when the connection halts. `reason` is one of the reasons in
[Halts and errors](halts.md); `{:dump_failed, code}` keeps its MySQL error code.

### Transactions

`[:capstan, :transaction, :committed]` fires for each transaction delivered to the sink.
`change_count` is the number of row changes, counted before delivery. `sink_ms` is the duration of
the `handle_transaction/1` call. With `batch: [mode: :sink_owned]` the event fires when the
transaction joins a batch, and `sink_ms` is `0`.

`[:capstan, :transaction, :filtered]` fires for a committed transaction with no change in the
captured tables. The sink is not called and the checkpoint still advances.

`[:capstan, :transaction, :skipped]` fires for a transaction already in the checkpoint, such as one
the server sends again after a restart. The sink is not called. `reason` is `:already_processed`.

`[:capstan, :schema_change, :received]` fires after `handle_schema_change/2` returns `:ok` and the
statement is checkpointed. The metadata repeats the `Capstan.SchemaChange` fields of the same names.
`objects` is a list of `{schema, table}` tuples or `:unknown`.

`[:capstan, :assembler, :halt]` fires when decoding, delivery or a checkpoint write halts. For a tuple
reason such as `{:sink_error, reason}`, `reason` holds only the first element (`:sink_error`).

### Initial snapshot

`[:capstan, :snapshot, :started]` fires when the backfill starts; `table_count` is the number of
tables left to backfill. `[:capstan, :snapshot, :chunk_completed]` fires after each
`handle_snapshot/2` call returns `:ok`; an empty table produces one event with `row_count: 0`.
`[:capstan, :snapshot, :completed]` fires once every table is done. `[:capstan, :snapshot, :halt]`
reports a snapshot halt the same way as the assembler event.

## Attach handlers

Alert on every halt:

```elixir
require Logger

:telemetry.attach_many(
  "my-app-capstan-halts",
  [
    [:capstan, :connection, :halt],
    [:capstan, :assembler, :halt],
    [:capstan, :snapshot, :halt]
  ],
  fn event, _measurements, %{reason: reason}, _config ->
    Logger.error("capstan halted: #{inspect(event)} #{inspect(reason)}")
  end,
  nil
)
```

Count delivered changes:

```elixir
:telemetry.attach(
  "my-app-capstan-changes",
  [:capstan, :transaction, :committed],
  fn _event, %{change_count: count}, _metadata, _config ->
    MyApp.Metrics.add_delivered_changes(count)
  end,
  nil
)
```

With [`telemetry_metrics`](https://hexdocs.pm/telemetry_metrics/):

```elixir
import Telemetry.Metrics

[
  summary("capstan.transaction.committed.sink_ms", unit: :millisecond),
  counter("capstan.transaction.committed.count"),
  sum("capstan.transaction.committed.change_count"),
  counter("capstan.snapshot.chunk_completed.count"),
  counter("capstan.connection.halt.count"),
  counter("capstan.assembler.halt.count"),
  counter("capstan.snapshot.halt.count")
]
```

capstan does not measure the delay between a commit on the source and its delivery. Each
`Capstan.Transaction` carries `commit_ts`, the timestamp of the commit event in the source's binary
log, in whole seconds. Compare it with your own clock for an approximate lag, allowing for clock
skew between the two hosts.

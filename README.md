# capstan

[![CI](https://github.com/baselabs/capstan/actions/workflows/ci.yml/badge.svg)](https://github.com/baselabs/capstan/actions/workflows/ci.yml)
[![Hex.pm](https://img.shields.io/hexpm/v/capstan.svg)](https://hex.pm/packages/capstan)
[![Docs](https://img.shields.io/badge/hex-docs-8e7ce6.svg)](https://hexdocs.pm/capstan)
[![License](https://img.shields.io/hexpm/l/capstan.svg)](https://github.com/baselabs/capstan/blob/main/LICENSE)
[![Run in Livebook](https://livebook.dev/badge/v1/blue.svg)](https://livebook.dev/run?url=https%3A%2F%2Fgithub.com%2Fbaselabs%2Fcapstan%2Fblob%2Fmain%2Fdocumentation%2Ftutorials%2Fgetting-started.livemd)

capstan is change data capture for MySQL in Elixir. It connects to MySQL 8.0, 8.4 or Amazon Aurora
MySQL as a replica, reads the row-based binary log from a GTID position, and delivers each committed
transaction to a sink module you write. It runs as a supervisor in your application: no separate
service, no JVM and no native code.

## Why use it

- **No lost or invented changes.** Delivery is at least once, or effectively once when the sink
  stores its position with its data. Any condition that could lose or corrupt data stops the
  pipeline with a named reason instead.
- **Whole transactions, typed values.** The sink receives committed transactions in commit order,
  with column values as Elixir terms: integers, `Decimal`, `Date`, `DateTime`, JSON terms.
- **Backfill and stream in one pipeline.** An optional snapshot delivers existing rows, then hands
  over to the stream with no gap and no duplicate.
- **Value-free by design.** capstan puts no row value, statement text or password in its errors, log
  lines or telemetry events.

## Install

Add capstan to your dependencies in `mix.exs`, then run `mix deps.get`:

```elixir
{:capstan, "~> 2.0"}
```

## Example

A sink receives each committed transaction and returns its position. This pipeline prints the
changes to one table and keeps its checkpoint in memory:

```elixir
defmodule MyApp.PrintSink do
  @behaviour Capstan.Sink

  @impl true
  def handle_transaction(%Capstan.Transaction{} = txn) do
    Enum.each(txn.changes, fn change ->
      IO.inspect({change.op, change.table, change.record}, label: txn.gtid)
    end)

    {:ok, txn.position}
  end

  @impl true
  def handle_schema_change(%Capstan.SchemaChange{}, _position), do: :ok
end

{:ok, _pipeline} =
  Capstan.start_link(
    connection: [
      host: "127.0.0.1",
      port: 3306,
      username: "capstan",
      password: System.fetch_env!("CAPSTAN_PASSWORD"),
      ssl_opts: [cacertfile: "/etc/myapp/mysql-ca.pem"]
    ],
    server_id: 4242,
    sink: MyApp.PrintSink,
    checkpoint_store: [module: Capstan.CheckpointStore.InMemory],
    start_position: :current,
    tables: [{"shop", "orders"}]
  )
```

`server_id` must be unique among the source's replicas. The source needs
`binlog_format=ROW`, `binlog_row_image=FULL`, `binlog_row_metadata=FULL`, `gtid_mode=ON` and the
other settings on the compatibility page. For production, replace the in-memory store with a
durable one and start from the stored checkpoint; see
[Write an idempotent sink](documentation/how-to/write-an-idempotent-sink.md).

## Documentation

- **Tutorial:** [Getting started](documentation/tutorials/getting-started.livemd), a Livebook that
  streams, kills and resumes a pipeline against a local MySQL.
- **Topics:** [Delivery and checkpoints](documentation/topics/delivery/delivery-and-checkpoints.md),
  [Schema changes](documentation/topics/delivery/schema-changes.md),
  [Initial snapshot](documentation/topics/snapshots/initial-snapshot.md),
  [Halts and errors](documentation/topics/operations/halts.md),
  [Telemetry](documentation/topics/operations/telemetry.md).
- **How-to:** [Write an idempotent sink](documentation/how-to/write-an-idempotent-sink.md),
  [Start from now](documentation/how-to/start-from-now.md),
  [Backfill existing rows](documentation/how-to/backfill-existing-rows.md),
  [Batch deliveries](documentation/how-to/batch-deliveries.md),
  [Connect over TLS](documentation/how-to/connect-over-tls.md),
  [Stream from Amazon Aurora MySQL](documentation/how-to/stream-from-aurora-mysql.md),
  [Stream XA transactions](documentation/how-to/stream-xa-transactions.md),
  [Upgrading to 2.0](documentation/how-to/upgrade-to-2-0.md).
- **Reference:** the [module documentation](https://hexdocs.pm/capstan/Capstan.html),
  [usage rules](usage-rules.md) for AI coding agents, the [changelog](CHANGELOG.md) and the
  [architecture decision records](docs/adr/index.md).

Runnable examples live in
[`examples/`](https://github.com/baselabs/capstan/tree/main/examples). To contribute, see
[CONTRIBUTING.md](https://github.com/baselabs/capstan/blob/main/CONTRIBUTING.md); to report a
vulnerability, see [SECURITY.md](SECURITY.md).

## Compatibility

MySQL 8.0 and 8.4, Amazon Aurora MySQL version 3, Elixir 1.15 or later, Erlang/OTP 26 or later.
Server settings, privileges and dependency floors are on the
[compatibility page](documentation/topics/source/compatibility.md).

## License

MIT. See [LICENSE](https://github.com/baselabs/capstan/blob/main/LICENSE).

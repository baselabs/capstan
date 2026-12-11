# Delivery and checkpoints

This page explains what a sink receives, when capstan records progress, and which delivery guarantee
each checkpoint mode gives. Read it before you write a sink or a checkpoint store.

## What the sink receives

capstan delivers committed transactions one at a time, in the order the source committed them. Each
arrives whole as a `Capstan.Transaction`: a statement that changed two rows arrives as one transaction
with two `Capstan.Change` entries, never as two deliveries. Rolled-back work is never delivered.

`txn.changes` is typed `Enumerable.t()`. Enumerate it once, in a single pass, with `Enum.each/2`,
`Enum.reduce/3`, `for` or a stream pipeline. Do not call `length/1` or `Enum.count/1` on it, and do
not enumerate it twice.

Each change carries `op` (`:insert`, `:update` or `:delete`), `schema`, `table`, `record` (the row
after the change) and `old_record` (the row before it). Column names are strings. Column values are
typed Elixir terms, described in `Capstan.Change`.

Self-committing DDL arrives separately through `handle_schema_change/2`; see
[Schema changes](schema-changes.md).

## Choosing tables

`tables:` is the capture list: `[{"shop", "orders"}, {"shop", "customers"}]`, or `:all` (the
default). Changes to other tables are dropped before decoding. A transaction that touched no
captured table is not delivered, but capstan still records it as processed, so the checkpoint keeps
moving during quiet periods.

## The checkpoint

The checkpoint is a GTID set: every transaction capstan has processed, delivered or filtered. It is
the only position capstan persists. `Capstan.Position` also carries a binlog file name and offset
for diagnostics; those are never persisted and never used for ordering.

To check whether a transaction is already applied, test membership in a parsed set:

```elixir
set = Capstan.Gtid.parse(applied_gtid_set)
[uuid, gno] = String.split(txn.gtid, ":")
Capstan.Gtid.member?(set, {uuid, String.to_integer(gno)})
```

Never compare GTIDs by number. A GTID set can have gaps after a failover, a purge or with several
sources, and a numeric comparison skips or repeats transactions without any error.

## Checkpoint modes

| Mode | Configure | Guarantee | You implement |
| --- | --- | --- | --- |
| Library-owned | `checkpoint_store: [module: MyStore]` | at least once | a `Capstan.CheckpointStore` |
| Sink-owned | omit `checkpoint_store:` | effectively once | `checkpoint/0` on the sink |

**Library-owned.** capstan calls `handle_transaction/1`, then writes the new position to your
checkpoint store. A crash between the two delivers the same transaction again after a restart, so
the sink must make a repeated delivery harmless. An upsert keyed on the primary key does that. See
[Write an idempotent sink](../../how-to/write-an-idempotent-sink.md).

**Sink-owned.** Leave out `checkpoint_store:` and implement `checkpoint/0`. In
`handle_transaction/1`, write the changes and `txn.position.gtid_set` in one database transaction,
then return `{:ok, txn.position}`. On start capstan reads the position back from `checkpoint/0`.
Because data and position commit together, a crash cannot leave one without the other: no
transaction is repeated or lost. The guarantee holds only if your write really is atomic.

A store implements `start_link/1`, `read/1` and `write/2`. capstan starts it under the pipeline
supervisor with `start_link(options)` and passes the returned pid to `read/1` and `write/2`.
`Capstan.CheckpointStore.InMemory` keeps the position only for the life of its process; use it for
tests. A failed `write/2` is retried five times, then the pipeline halts.

## Batching

`batch: [max_transactions: 1000, flush_ms: 500, mode: :lib_owned]` groups checkpoint work. A batch
closes when it holds `max_transactions` transactions, when its oldest entry is `flush_ms` old,
before a schema change is delivered, when an initial snapshot needs the current position, and on a
halt. Both values must be positive integers; they default to `1000`
and `500`.

- **`mode: :lib_owned`** (the default mode) keeps one `handle_transaction/1` call per transaction and
  writes the checkpoint once per batch. A crash can repeat up to one batch of transactions.
- **`mode: :sink_owned`** replaces `handle_transaction/1` calls with one
  `handle_batch(transactions, position)` call per batch. `transactions` is a list of
  `Capstan.Transaction` structs. Write all of them and `position` in one atomic write and return
  `{:ok, position}`.

Leave out `batch:` for one checkpoint write per transaction.

## Start positions

`start_position:` decides where the first binlog read begins.

| Value | Starts from |
| --- | --- |
| `:checkpoint` (default) | the stored checkpoint (store or `checkpoint/0`) |
| `%Capstan.Position{gtid_set: set}` | `set`, on every start, ignoring the stored checkpoint |
| `:current` | the server's `@@global.gtid_executed`, read on every start, ignoring the stored checkpoint |

With `:checkpoint` and an empty store, capstan asks the server for its entire retained history. A
server that has purged old binary logs refuses, and the pipeline halts `:data_gap`. A server with
full history delivers all of it.

`:current` and an explicit position apply on every start, so a pipeline restarted with them skips
whatever committed while it was down. Use them for a first start only, or seed the store once
instead, as [Start from now](../../how-to/start-from-now.md) shows.

## Liveness and reconnects

| Option | Default | Meaning |
| --- | --- | --- |
| `heartbeat_period_ms` | `15_000` | The server sends a heartbeat after this much idle time. |
| `stream_timeout_ms` | `60_000` | Reconnect when nothing arrives for this long. Must be greater than `heartbeat_period_ms`. |
| `reconnect_backoff` | `1_000` | Milliseconds between reconnect attempts. |
| `max_command_retries` | `5` | Failed connection attempts allowed in a row, and established connections that may drop, before a halt. `0` halts on the first failure. |

The timer values must be positive integers no greater than 4,294,967,295 ms.

## Memory

capstan holds each transaction in memory from its first event to delivery, so peak memory follows the
largest transaction on the source. A compressed transaction larger than 1 GiB halts
`:payload_too_large`. An initial snapshot adds one chunk of at most `chunk_size` rows.

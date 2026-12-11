# Start from now

This guide sets the position a new pipeline starts from, so it streams only transactions committed
after it starts instead of the source's whole retained history. Follow it for every new pipeline
that does not need old changes, and for any source whose older binary logs are purged.

## Why a first start needs a position

A checkpoint store that holds nothing asks the server for every transaction it still retains. A
server that has purged its oldest binary logs refuses, and the pipeline halts `:data_gap`. A server
with complete history sends all of it. The [preflight script](https://github.com/baselabs/capstan/blob/main/scripts/capstan-preflight.sql) shows which case a source is
in; see [Compatibility](../topics/source/compatibility.md).

## Seed the store once (recommended)

Read the server's executed GTID set and write it to the store before the first start. Every later
start resumes from the checkpoint as usual.

```sql
SELECT @@global.gtid_executed;
```

```elixir
gtid_executed = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-1042"

{:ok, store} = MyApp.CheckpointStore.start_link(pipeline: "orders")
{:ok, nil} = MyApp.CheckpointStore.read(store)
:ok = MyApp.CheckpointStore.write(store, gtid_executed)
```

The `{:ok, nil}` match refuses to overwrite a checkpoint that already exists. In a sink-owned
pipeline, write the same string where `checkpoint/0` reads it.

## Or choose the position per start

`start_position:` overrides the stored checkpoint on every start where it is set:

```elixir
start_position = if first_start?, do: :current, else: :checkpoint

Capstan.start_link(
  connection: connection,
  server_id: 4242,
  sink: MyApp.OrdersSink,
  checkpoint_store: [module: MyApp.CheckpointStore, options: [pipeline: "orders"]],
  start_position: start_position
)
```

`:current` reads `@@global.gtid_executed` when the pipeline starts. `%Capstan.Position{gtid_set: set}`
starts from a set you choose. Do not leave either one set permanently: a restart would skip every
transaction committed while the pipeline was down.

## Rows that already exist

Starting from now skips the rows already in the tables. To deliver those first, add a `snapshot:`
block; capstan seeds the checkpoint itself and hands over from the backfill to the stream. See
[Initial snapshot](../topics/snapshots/initial-snapshot.md).

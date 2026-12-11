# Initial snapshot

This page explains how capstan backfills rows that existed before a pipeline started and hands over
to the stream without a gap or a duplicate. Read it before you add a `snapshot:` block, and when you
plan the source privileges and keys for a backfill.

## How it works

With a `snapshot:` block, capstan reads every snapshot table in primary key order, in chunks of
`chunk_size` rows, while the stream runs. Each chunk is read under a short `LOCK TABLES ... READ`,
which pins the exact GTID position the chunk reflects. capstan then holds back streamed changes the
chunk already contains and lets later ones through, so the sink sees each row's latest state once.

Progress is stored per table in a `Capstan.SnapshotStore`. A restart resumes each table after its last
delivered key instead of reading from the beginning. Once every table is done, the stored state is
`:complete` and the pipeline runs as a plain stream.

## Configure it

```elixir
Capstan.start_link(
  connection: connection,
  server_id: 4242,
  sink: MyApp.Sink,
  checkpoint_store: [module: MyApp.CheckpointStore],
  tables: [{"shop", "orders"}, {"shop", "customers"}],
  snapshot: [
    tables: [{"shop", "orders"}],
    store: [module: MyApp.SnapshotStore],
    chunk_size: 4096
  ]
)
```

| Option | Default | Meaning |
| --- | --- | --- |
| `tables` | the capture list | Tables to backfill. Every one must also be in `tables:`. `:all` is allowed only when the capture list is `:all`. |
| `store` | required | `[module: MyStore, options: []]`, a `Capstan.SnapshotStore` started like a checkpoint store. |
| `chunk_size` | `4096` | Rows per chunk. It bounds both the lock time and the memory for one chunk. |

An initial snapshot needs a library-owned `checkpoint_store:`. The source account needs `SELECT` and
`LOCK TABLES` on the snapshot tables; see [Compatibility](../source/compatibility.md).

With `tables: :all`, capstan lists the base tables outside `mysql`, `information_schema`,
`performance_schema` and `sys` when the backfill first starts. Views and temporary tables are left
out. The stored state then fixes that list for later restarts.

## The sink side

Snapshot rows arrive through `handle_snapshot(changes, meta)`:

- `changes` is a list of `Capstan.Change` with `op: :snapshot`, `record` set to the full row and
  `old_record` set to `nil`. Unlike streamed changes, it is a concrete list.
- Column values are the same terms streamed rows use, described in `Capstan.Change`.
- `meta` is a `Capstan.Snapshot.Meta` with `schema`, `table`, `chunk_seq`, `g` (the chunk's GTID
  position) and `final_chunk?`.

Apply every snapshot row as an upsert keyed on the primary key. A streamed change can supersede a
snapshot row, and after a crash the last chunk can arrive again; an upsert makes both harmless.
Return `:ok`, or `{:error, reason}` to halt.

Every table gets exactly one chunk with `final_chunk?: true`. An empty table gets one empty final
chunk, so a sink can wait on that flag per table.

## Supported keys

capstan orders chunks by the primary key, or by a unique key whose columns are all `NOT NULL` when
there is no primary key. The key's columns must be integers (signed or unsigned), `BINARY`,
`VARBINARY`, `CHAR` or `VARCHAR` (any character set and collation), or a composite of them.

capstan compares string keys by the weights the server computes for the column's collation. A
backfill of a string-keyed table therefore costs one extra query on the source for each streamed
transaction that carries a new key. A composite key scans its index once per chunk.

`TEXT`, `ENUM`, `SET`, `DECIMAL`, floating point and temporal key columns are refused with
`:snapshot_pk_unsupported_type`, because capstan cannot reproduce MySQL's order for them exactly or
cheaply.

## Changing the configuration

The stored state fixes the snapshot table set. Adding or removing a snapshot table after a backfill
has started halts `:snapshot_config_drifted`. To backfill a different set, delete the stored snapshot
state; the next start reads the configuration again.

A DDL statement that names an unfinished table halts `:snapshot_schema_drifted`; see
[Schema changes](../delivery/schema-changes.md). An unresolved XA transaction holding locks on a
snapshot table makes the chunk lock wait until it resolves.

Every snapshot halt reason, with its next action, is in [Halts and errors](../operations/halts.md).

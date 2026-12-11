# Reference pipeline: a durable MySQL to MySQL replicator

This example runs capstan as an OTP release that copies one table from a source MySQL to a
destination MySQL. It is for developers who want a complete, durable consumer to read or copy.
One `docker compose up` brings up the whole stack:

```
MySQL 8.0 (source, ROW binlog + GTID) ──binlog──> [this app] ──> MySQL 8.0 (destination)
                                                   ├─ value-free receipts (cdc_receipts)
                                                   ├─ idempotent mirror (orders)
                                                   └─ durable GTID checkpoint (capstan_checkpoint)
```

It is the runnable form of the
[Write an idempotent sink](../../documentation/how-to/write-an-idempotent-sink.md) guide. The sink
records every delivery without row values, applies changes idempotently (capstan delivers at least
once with a library-owned checkpoint), and stores the processed GTID set, so a restart resumes where
it stopped. That holds across a replica cutover too, because the position is a GTID set, not a
binlog file offset.

All credentials here are throwaway local-example values, not secrets.

## Run it

```bash
cd examples/replication_pipeline
docker compose up -d --build          # source + destination + pipeline
```

The first boot builds an OTP release and takes a few minutes. Then write and read rows:

```bash
# write a row on the source
docker compose exec source-mysql mysql -pprobe example_src \
  -e "INSERT INTO orders (id, note) VALUES (1, 'hello'), (2, 'world')"

# see it on the destination: the mirror and the value-free receipts
docker compose exec dest-mysql mysql -pprobe example_dst \
  -e "SELECT * FROM orders; SELECT txn_gtid, schema_name, table_name, op FROM cdc_receipts"
```

### Prove the durability

```bash
docker compose restart pipeline                     # kill/restart mid-life
docker compose exec source-mysql mysql -pprobe example_src \
  -e "INSERT INTO orders (id, note) VALUES (3, 'after restart')"
docker compose exec dest-mysql mysql -pprobe example_dst \
  -e "SELECT id, note FROM orders ORDER BY id;      -- 3 rows, ids 1..3
      SELECT COUNT(*) AS receipts FROM cdc_receipts;" -- no re-delivery of 1..2
```

The checkpoint row (`capstan_checkpoint`) is what made that resume gap-free.

## What each piece teaches

| Piece | The lesson |
| --- | --- |
| `ReplicationPipeline.Sink` | receipts carry GTID, schema, table and op, never a row value; the ledger is not deduplicated, so a repeated delivery stays visible |
| `ReplicationPipeline.Materializer` | idempotent upsert-by-PK is what turns at-least-once delivery into exactly-once effects |
| `ReplicationPipeline.CheckpointStore` | the durable GTID-set watermark in the destination DB; query faults return value-free errors and capstan applies retry-then-halt |
| `ReplicationPipeline.BootSeed` | the first-boot position seed: an empty checkpoint requests the server's whole retained history, and a server that has purged some of it halts `:data_gap`. Seeding once is safe; a persistent `start_position: :current` skips changes made while the pipeline was down |
| `docker-compose.yml` (source flags) | the six source settings capstan checks at every connect |

The mirror is minimal on purpose: one table with an `id` primary key. A real deployment extends
`Materializer` per table.

Teardown: `docker compose down -v`.

## CI

The `reference-example` CI job builds this stack and runs the sequence above: insert, check the
mirror, receipts and checkpoint, restart the pipeline, and check that no receipt repeats. A change
to capstan's sink API that breaks this example fails CI.

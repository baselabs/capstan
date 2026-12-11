# Halts and errors

This page lists every reason capstan refuses to start or stops a running pipeline, with the cause and
what to do next. Use it when `Capstan.start_link/1` returns an error, when a halt event reaches your
monitoring, or when you write alerting for a pipeline.

## How a failure reaches you

capstan fails in one of two ways, and every reason it gives you is value-free: no row value, column
value, statement text or password appears in it.

- **Start-up refusal.** `Capstan.start_link/1` returns `{:error, reason}` and starts nothing that
  keeps running. Option validation finishes before any socket opens.
- **Runtime halt.** A running pipeline stops its children with exit reason
  `{:shutdown, {:halt, reason}}` and emits one of the halt events in
  [Telemetry](telemetry.md). Children are `restart: :temporary`, so nothing restarts on its own.

After a runtime halt the pipeline supervisor process stays alive with no children. Read the reason,
fix the cause, then call `Capstan.stop/1` and start the pipeline again. Restarting without fixing
the cause usually halts again with the same reason.

A tuple reason such as `{:sink_error, reason}` keeps your own term in its second element. The
`[:capstan, :assembler, :halt]` and `[:capstan, :snapshot, :halt]` events report only the first
element (`:sink_error`), so your own term never reaches telemetry.

## Start-up refusals

| Reason | Cause | Next action |
| --- | --- | --- |
| `:unknown_option` | An option key outside the documented set, at the top level or inside `connection:`, `snapshot:`, `batch:` or a store block. | Check the spelling against `Capstan.start_link/1`. A misspelled key is never ignored. |
| `:config_invalid` | A required option is missing or has the wrong shape or range: `connection:` without `host`, `port` or `username`, a non-positive `chunk_size`, a timer above 4,294,967,295 ms, an unknown `auth_plugins` entry and similar. | Compare each option with the types in `Capstan.start_link/1`. |
| `:server_id_required` | `server_id` is missing or not a positive integer. | Pass a `server_id` no other replica of this source uses. |
| `:tls_verification_unspecified` | TLS is on (the default) and `ssl_opts` names neither a CA (`cacertfile`, `cacerts`) nor `verify`. | Choose a posture; see [Connect over TLS](../../how-to/connect-over-tls.md). |
| `:invalid_liveness_config` | `stream_timeout_ms` is not greater than `heartbeat_period_ms`. | Raise `stream_timeout_ms`; the default is four heartbeats. |
| `:invalid_sink` | `sink:` is not a loaded module. | Pass the sink module and make sure it compiles. |
| `:sink_missing_handle_transaction` | The sink does not export `handle_transaction/1`. | Implement it; every pipeline needs it. |
| `:sink_missing_handle_schema_change` | The sink does not export `handle_schema_change/2`. | Implement it; see [Schema changes](../delivery/schema-changes.md). |
| `:sink_missing_checkpoint` | No `checkpoint_store:` is configured and the sink does not export `checkpoint/0`. | Add a `checkpoint_store:` or implement `checkpoint/0`; see [Delivery and checkpoints](../delivery/delivery-and-checkpoints.md). |
| `:sink_missing_handle_snapshot` | A `snapshot:` block is configured and the sink does not export `handle_snapshot/2`. | Implement it; see [Initial snapshot](../snapshots/initial-snapshot.md). |
| `:sink_missing_handle_batch` | `batch: [mode: :sink_owned]` is configured and the sink does not export `handle_batch/2`. | Implement it, or use `mode: :lib_owned`. |
| `:checkpoint_store_required` | `checkpoint_store:` is present but has no `module`, or is not a keyword list; or `snapshot:` is set without a `checkpoint_store:`. | Pass `checkpoint_store: [module: MyStore, options: []]`. |
| `:snapshot_table_not_captured` | A snapshot table is outside the `tables:` capture list, or `snapshot: [tables: :all]` is used with a concrete capture list. | Capture every snapshot table, or list the snapshot tables explicitly. |
| `{:start_position_current_read_failed, reason}` | `start_position: :current` could not connect or read `@@global.gtid_executed`. | Check the connection options and that the source is reachable. |
| your store's or sink's `{:error, reason}` | The checkpoint store's `read/1` or the sink's `checkpoint/0` failed at start. | Fix the store or the database behind it. |

## Server preconditions

Checked at every connect. The first five halt at once, because reconnecting cannot change a server
setting. See [Compatibility](../source/compatibility.md) for the required values.

| Reason | Cause | Next action |
| --- | --- | --- |
| `:binlog_format_not_row` | `binlog_format` is not `ROW`. | Set it to `ROW` and restart the server. |
| `:binlog_row_image_not_full` | `binlog_row_image` is not `FULL`. | Set it to `FULL`. |
| `:binlog_row_metadata_not_full` | `binlog_row_metadata` is not `FULL`. | Set it to `FULL`. |
| `:binlog_row_value_options_not_empty` | `binlog_row_value_options` is `PARTIAL_JSON`, which logs JSON diffs instead of values. | Set it to the empty string. |
| `:gtid_mode_not_on` | `gtid_mode` is not `ON`. | Enable GTIDs (`gtid_mode=ON`, `enforce_gtid_consistency=ON`). |
| `:precondition_query_failed` | The six-variable query returned an unexpected shape. | Check that the source is MySQL 8.0, 8.4 or Aurora MySQL version 3. |
| `:binlog_disabled` | `log_bin` is off. A managed failover can report this briefly, so capstan retries it against `max_command_retries` and halts with this reason when the budget runs out. | Enable the binary log. On Aurora, set `binlog_format` in the DB cluster parameter group and reboot the writer. |

## Connection

| Reason | Cause | Next action |
| --- | --- | --- |
| `:data_gap` | The source has purged binary logs the pipeline still needs. A first start with an empty checkpoint against a server with a non-empty `gtid_purged` also lands here. | Seed the checkpoint, or start with `start_position: :current` and backfill with a snapshot. Resuming past a gap would skip transactions silently. |
| `:source_identity_mismatch` | The checkpoint holds GTIDs this server never executed, usually because the pipeline points at a different server than the one that wrote the checkpoint. | Point the pipeline at the right server, or reseed the checkpoint for this one. |
| `:server_id_conflict` | An established connection to the same server dropped more than `max_command_retries` times, or the server refused the dump because another replica uses this `server_id`. MySQL 8.0 evicts a duplicate replica by dropping its connection. | Give the pipeline a `server_id` unique in the topology. A failover to a different server does not count toward this budget. |
| `:stream_stalled` | No event or heartbeat arrived within `stream_timeout_ms`, and reconnecting did not cure it within the budget. | Check the network path to the source. |
| `:command_retries_exhausted` | Connecting, authenticating or the connect-time queries failed more than `max_command_retries` times in a row. | Check host, port, credentials, TLS options and the account's privileges. |
| `:checksum_negotiation_failed` | The server refused the binlog checksum negotiation. | Check that the source is a supported MySQL version. |
| `:unrecognized_dump_error` | The server refused the binlog dump with error 1236 and a message capstan does not recognize. | Read the server's error log at that time. |
| `{:dump_failed, code}` | The server refused the binlog dump with MySQL error `code`. | Look up the error code. |
| `:unexpected_stream_packet` | The server sent a packet that is not a binlog event during streaming. | Report it with the server version. |
| `:receiver_down` | The delivery process stopped, usually after its own halt. | Read the delivery halt reported just before it. |

## Delivery and decoding

| Reason | Cause | Next action |
| --- | --- | --- |
| `{:sink_error, reason}` | `handle_transaction/1`, `handle_schema_change/2` or `handle_batch/2` returned `{:error, reason}`. The checkpoint did not advance, so the transaction is delivered again after a restart. | Fix what made the sink fail, then restart. |
| `{:checkpoint_read_failed, reason}` | The checkpoint store's `read/1` failed while the delivery process started. | Fix the store or its backing database. |
| `{:checkpoint_write_failed, reason}` | The checkpoint store's `write/2` failed five more times after the first failure, or returned `{:error, :config_invalid}`, which is not retried. | Fix the store; the transaction is delivered again after a restart. |
| `{:assembler_error, reason}` | The binary log could not be decoded or assembled. `reason` is one of the entries below. | See the entry. |
| `:unsupported_transaction_shape` | An XA transaction was prepared while `xa: :refuse` (the default) is set. Its rows are never delivered. | Set `xa: :track`; see [Stream XA transactions](../../how-to/stream-xa-transactions.md). |
| `{:event_parse_failed, reason}` | An event failed its CRC check or was truncated. | Check for a proxy or network device altering traffic, then restart. |
| `{:event_decode_crashed, error}` | Decoding an event raised. `error` is a `Capstan.Error` naming only the exception module. | Report it with the server version and the table definition. |
| `{:event_processing_crashed, error}` | Your sink or checkpoint store raised instead of returning `{:error, reason}`, or processing an event raised. `error` names only the exception module. | Check the sink and store for the exception named, then restart. |

Reasons inside `{:assembler_error, reason}`:

| Reason | Cause |
| --- | --- |
| `{:unsupported_column_type, detail}` | A column type or value capstan cannot represent faithfully, such as a partly zero date, a time outside `[00:00:00, 24:00:00)`, a JSON number that would lose digits, or a pre-MySQL 5.6 temporal format. `detail` names the column position and type, never the value. |
| `:unmapped_table_id` | A row event names a table the stream never described. |
| `:begin_without_gtid`, `:query_without_gtid`, `:rows_without_transaction`, `:terminator_without_transaction`, `:gtid_within_open_transaction` | The event sequence does not form valid transactions. |
| `:unknown_event_type` | An event type capstan does not know. |
| `{:payload_header, _}`, `{:payload_inflate, _}`, `{:payload_inner, _}`, `:payload_too_large` | A compressed transaction is malformed, uses a method other than zstd, or would inflate past 1 GiB. Nothing from it is delivered. |

## XA transactions

These apply only with `xa: :track`.

| Reason | Cause | Next action |
| --- | --- | --- |
| `:xa_prepared_pool_exhausted` | More prepared XA transactions are waiting than `max_prepared_transactions` allows. | Raise `max_prepared_transactions`, or resolve the waiting transactions on the source. |
| `:xa_prepared_gtid_mismatch` | A prepare event carried a GTID that does not match its transaction. | Report it with the server version. |
| `:xa_commit_without_prepare`, `:xa_rollback_without_prepare` | A commit or rollback arrived for a prepare capstan never saw and did not find with `XA RECOVER`. | Check that the account has `XA_RECOVER_ADMIN`. |

## Initial snapshot

The bootstrap reasons come back from `Capstan.start_link/1`. The rest stop a running pipeline and
emit `[:capstan, :snapshot, :halt]`.

| Reason | When | Cause | Next action |
| --- | --- | --- | --- |
| `:snapshot_config_drifted` | bootstrap | `snapshot: [tables: ...]` no longer matches the tables in the stored snapshot state. | Restore the configured set, or delete the stored snapshot state to backfill the new set from the start. |
| `:snapshot_no_base_tables` | bootstrap | `tables: :all` found no base tables outside the system schemas. | Check the account's `SELECT` privileges and that it points at the right server. |
| `:snapshot_table_enumeration_failed` | bootstrap | Listing the base tables for `:all` failed. | Check the account's `SELECT` privileges. |
| `:snapshot_table_no_primary_key` | bootstrap | A snapshot table has neither a primary key nor a unique key whose columns are all `NOT NULL`. | Add a primary key, or leave the table out of the snapshot. |
| `:snapshot_pk_unsupported_type` | bootstrap | A key column is outside the supported set: integers, `BINARY`, `VARBINARY`, `CHAR`, `VARCHAR` and composites of them. `TEXT`, `ENUM`, `SET`, `DECIMAL`, floating point and temporal keys are refused. | Use a supported key, or leave the table out of the snapshot. |
| `:snapshot_collation_contract_violated` | bootstrap | The server's collation weights disagreed with its own `ORDER BY` for a string key. | Report it with the server version and the column's collation. |
| `{:unsupported_column_type, detail}` | bootstrap or runtime | A snapshot column type or value capstan cannot represent faithfully. | As for the stream entry above. |
| `:snapshot_query_connect_failed` | bootstrap or runtime | The snapshot's query connection could not connect or authenticate. | Check connection options and privileges. |
| `:snapshot_source_mismatch` | bootstrap or runtime | The query connection reached a different server (`@@server_uuid`) than the stream. | Point both at one server; do not put a load balancer across replicas in front of capstan. |
| `:snapshot_bootstrap_gtid_read_failed` | bootstrap | Reading `@@global.gtid_executed` for the snapshot start failed. | Check privileges, then restart. |
| `:snapshot_state_read_failed`, `:snapshot_state_write_failed` | bootstrap or runtime | The snapshot store failed after its retries. | Fix the snapshot store. |
| `:snapshot_bootstrap_crashed` | bootstrap | A store raised during the bootstrap instead of returning `{:error, reason}`. | Fix the store, or make it return errors. |
| `:snapshot_lock_unavailable` | runtime | `LOCK TABLES ... READ` failed past its retries: a missing privilege or a lock wait timeout. | Grant `LOCK TABLES`; check for long transactions on the table. |
| `:snapshot_chunk_read_failed` | runtime | A chunk read failed past its retries. | Check the source, then restart; the backfill resumes from its cursor. |
| `:snapshot_pk_weight_failed` | runtime | Resolving a string key's collation weight failed past its retries. | Check the source, then restart. |
| `:snapshot_schema_drifted` | runtime | A table changed structure while its backfill was unfinished, or a DDL statement with unknown scope arrived during the backfill. | Delete the stored snapshot state for a fresh backfill, then restart. |
| `{:snapshot_sink_error, reason}` | runtime | `handle_snapshot/2` returned `{:error, reason}`. | Fix the sink; the chunk is delivered again after a restart. |
| `{:snapshot_processing_crashed, error}` | runtime | The snapshot path raised. | Report it with the server version. |
| `:snapshot_coordinator_down` | runtime | The snapshot process stopped without a halt. | Restart; the backfill resumes from its cursor. |

During a snapshot, a DDL drift also stops delivery: the stream side reports
`{:sink_error, :snapshot_schema_drifted}` on `[:capstan, :assembler, :halt]`.

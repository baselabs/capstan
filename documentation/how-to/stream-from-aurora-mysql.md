# Stream from Amazon Aurora MySQL

This guide configures an Amazon Aurora MySQL version 3 cluster as a capstan source and sizes a
pipeline to ride out failovers. It covers what differs from a self-managed server; the general
requirements are in [Compatibility](../topics/source/compatibility.md).

## 1. Turn on the binary log in the cluster parameter group

Set these in the **DB cluster** parameter group, not the instance group, then reboot the writer:

| Parameter | Value |
| --- | --- |
| `binlog_format` | `ROW` |
| `binlog_row_image` | `FULL` |
| `binlog_row_metadata` | `FULL` |
| `gtid-mode` | `ON` |
| `enforce_gtid_consistency` | `ON` |

Leave `binlog_row_value_options` empty. With the group's `binlog_format` left `OFF`, Aurora disables
the binary log but still reports `binlog_format` as `ROW`. capstan reads `log_bin` as well, so that
case halts `:binlog_disabled` instead of streaming nothing.

## 2. Keep binary logs long enough

Aurora's retention is a stored procedure, not a server variable:

```sql
CALL mysql.rds_set_configuration('binlog retention hours', 168);
CALL mysql.rds_show_configuration;
```

The default (`NULL`) purges binary logs soon after they are written; AWS documents that they are
usually kept less than a day. Set the retention to cover the longest pipeline outage you accept.
Version 3 allows up to 2160 hours (90 days). A pipeline down for longer halts `:data_gap` on restart.

## 3. Prepare the account

Aurora creates its master user with `mysql_native_password`, unlike stock MySQL 8.0. capstan only
accepts `caching_sha2_password` unless told otherwise, so create a dedicated account with it:

```sql
CREATE USER 'capstan'@'%' IDENTIFIED WITH caching_sha2_password BY '...';
GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT, LOCK TABLES ON *.* TO 'capstan'@'%';
```

Add `GRANT XA_RECOVER_ADMIN ON *.* TO 'capstan'@'%'` if you use `xa: :track`.

## 4. Connect to the cluster endpoint

Readers share the parameter group but do not serve binary logs; a reader endpoint halts
`:binlog_disabled`. Use the cluster (writer) endpoint and the AWS RDS CA bundle:

```elixir
Capstan.start_link(
  connection: [
    host: "mydbcluster.cluster-c7tj4example.us-east-1.rds.amazonaws.com",
    port: 3306,
    username: "capstan",
    password: password,
    ssl_opts: [cacertfile: "/etc/myapp/global-bundle.pem"]
  ],
  server_id: 4242,
  sink: MyApp.OrdersSink,
  checkpoint_store: [module: MyApp.CheckpointStore, options: [pipeline: "orders"]],
  max_command_retries: 120,
  reconnect_backoff: 5_000
)
```

Aurora's certificate names the endpoint host, so keep host name verification on: do not add
`server_name_indication: :disable`.

## 5. Size the retry budget for failovers

A failover drops the connection, and the new writer can briefly report the binary log as disabled.
capstan reconnects and retries both, counting them against `max_command_retries`. Aurora reports one
`@@server_uuid` for the whole cluster, so every failover also counts as a dropped connection to the
same server, and that count is kept for the life of the pipeline process.

`max_command_retries: 120` with `reconnect_backoff: 5_000` waits about ten minutes for a promotion,
which covered every failover in a test against a Serverless v2 cluster. Restart the pipeline
periodically, or raise the budget, if you expect more failovers than that between restarts.

## 6. Seed the first start

Aurora almost always has purged binary logs, so a pipeline started with an empty checkpoint halts
`:data_gap`. Seed the checkpoint first, or add a snapshot; see [Start from now](start-from-now.md).

If the promoted writer's `gtid_executed` does not contain the checkpoint, the pipeline halts
`:source_identity_mismatch`. Reseed the checkpoint rather than resume past it.

## Try failovers without AWS

The repository includes a simulator with three MySQL 8.0 servers behind an HAProxy endpoint that
flips between them. It reproduces the failover behavior above on your machine, with Docker:
[`scripts/aurora-sim`](https://github.com/baselabs/capstan/tree/main/scripts/aurora-sim). See
[CONTRIBUTING.md](https://github.com/baselabs/capstan/blob/main/CONTRIBUTING.md) for how to run
its tests.

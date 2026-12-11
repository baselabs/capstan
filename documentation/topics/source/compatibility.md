# Compatibility and source requirements

This page lists what capstan runs on and what it requires of the MySQL server it reads. Read it
before you point a pipeline at a new source, and when you upgrade Elixir, OTP or a dependency.
Every other page links here instead of repeating these facts.

## Supported versions

| Component | Supported | Tested in CI | Notes |
| --- | --- | --- | --- |
| MySQL | 8.0, 8.4 | `mysql:8.0`, `mysql:8.4` images | MySQL 5.7 and earlier lack `binlog_row_metadata`, so the connect-time check refuses them. |
| Amazon Aurora MySQL | version 3 | a three-node failover simulator | Version 2 (MySQL 5.7) is refused for the same reason as MySQL 5.7. See [Stream from Amazon Aurora MySQL](../../how-to/stream-from-aurora-mysql.md). |
| Elixir | `~> 1.15` | 1.15.8 and 1.19.7 | 1.15 is the floor declared in `mix.exs`. |
| Erlang/OTP | 26 and later | 26.2 and 28.5 | TLS uses OTP's `:ssl`; see [Connect over TLS](../../how-to/connect-over-tls.md). |

## Runtime dependencies

| Dependency | Requirement | Recommended floor | Reason |
| --- | --- | --- | --- |
| `decimal` | `~> 3.1` | 3.2.0 | 3.2.0 fixes unbounded allocation in `Decimal.round/3` ([GHSA-6c27-994x-c52f](https://github.com/ericmj/decimal/security/advisories/GHSA-6c27-994x-c52f)). Run `mix deps.update decimal` if your lock holds 3.1.x. |
| `jason` | `~> 1.4` | 1.4.0 | Decodes `JSON` columns. |
| `telemetry` | `~> 1.0` | 1.0.0 | Emits the events in [Telemetry](../operations/telemetry.md). |

capstan has no MySQL client dependency. The replication protocol client is part of the library and
uses only `:gen_tcp`, `:ssl` and `:crypto`.

## Required server variables

capstan reads six global variables at every connect and refuses to stream when one is wrong. Each
failure has its own reason, listed in [Halts and errors](../operations/halts.md).

| Variable | Required value | Refusal |
| --- | --- | --- |
| `binlog_format` | `ROW` | `:binlog_format_not_row` |
| `binlog_row_image` | `FULL` | `:binlog_row_image_not_full` |
| `binlog_row_metadata` | `FULL` | `:binlog_row_metadata_not_full` |
| `binlog_row_value_options` | empty (not `PARTIAL_JSON`) | `:binlog_row_value_options_not_empty` |
| `gtid_mode` | `ON` | `:gtid_mode_not_on` |
| `log_bin` | enabled | `:binlog_disabled` |

`enforce_gtid_consistency=ON` is required by MySQL itself whenever `gtid_mode=ON`; capstan does not
check it separately. `binlog_transaction_compression` can be `ON` or `OFF`: capstan decompresses
compressed transactions itself.

A server started with these flags satisfies every check:

```shell
--binlog-format=ROW --binlog-row-image=FULL --binlog-row-metadata=FULL \
--binlog-row-value-options= --gtid-mode=ON --enforce-gtid-consistency=ON --server-id=1
```

The binary log is on by default in MySQL 8.0 and 8.4, so `log_bin` needs no flag unless the server
runs with `--skip-log-bin`.

## Source account privileges

| Privilege | Needed for |
| --- | --- |
| `REPLICATION SLAVE` | reading the binary log |
| `REPLICATION CLIENT` | reading GTID state |
| `SELECT` | the connect-time checks and snapshot reads |
| `LOCK TABLES` | the initial snapshot's brief per-chunk lock |
| `XA_RECOVER_ADMIN` | `xa: :track`, which runs `XA RECOVER` at every connect |

```sql
CREATE USER 'capstan'@'%' IDENTIFIED WITH caching_sha2_password BY '...';
GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT, LOCK TABLES ON *.* TO 'capstan'@'%';
GRANT XA_RECOVER_ADMIN ON *.* TO 'capstan'@'%';
```

capstan authenticates with `caching_sha2_password` by default. To allow an account that uses
`mysql_native_password`, name it in `auth_plugins:`; capstan then logs one deprecation warning per
connect, because MySQL 9 removes that plugin.

## Check a source before you connect

[`scripts/capstan-preflight.sql`](https://github.com/baselabs/capstan/blob/main/scripts/capstan-preflight.sql)
is a read-only report. It prints a PASS or FAIL line for each required variable, the GTID state that
decides how a first start should be seeded, and the account's privileges:

```shell
mysql --host=HOST --port=PORT --user=ADMIN -p --force --table \
  < capstan-preflight.sql > capstan-preflight-report.txt
```

## Column types

Every column type MySQL 8.0 and 8.4 create decodes to a documented Elixir value. The full mapping,
including zero dates, `BIT`, `JSON` and spatial values, is in `Capstan.Change`. A value capstan
cannot represent faithfully halts the pipeline with `{:unsupported_column_type, detail}` rather than
delivering a wrong value. Temporal columns still stored in the format used before MySQL 5.6 (a
table never rebuilt since an old upgrade) halt the same way; rebuild the table to convert them.

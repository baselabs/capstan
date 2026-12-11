# Contributing to capstan

This guide covers building capstan, providing the MySQL servers its tests need, running each test
tier, and what a change must include. It is for anyone sending a pull request.

## Toolchain

`.tool-versions` pins the Erlang/OTP and Elixir versions CI uses; any version manager that reads it
works. CI also builds and runs the unit tests on the floor in `.github/toolchains/floor.tool-versions`
(Elixir 1.15, OTP 26), so do not use language features newer than Elixir 1.15.

```shell
mix deps.get
mix compile --warnings-as-errors
mix test
```

`mix test` runs the unit tests and needs no database: they decode real binlog bytes captured from
MySQL (`test/fixtures/binlog/`) and drive a mock server over a real loopback socket.

## MySQL servers for the integration tiers

The integration tiers connect to MySQL servers you provide; the test suite never starts one. Each
server needs the replication settings capstan checks and the `capstan_sha2` replication account,
which [`scripts/mysql-init/`](scripts/mysql-init) creates at first start.

```shell
# MySQL 8.0, the shared server the live and integration tiers stream from
docker run -d --name mysql-cdc-probe -p 127.0.0.1:11619:3306 \
  -e MYSQL_ROOT_PASSWORD=probe -e MYSQL_DATABASE=probe_db \
  -v "$PWD/scripts/mysql-init:/docker-entrypoint-initdb.d:ro" mysql:8.0 \
  --binlog-format=ROW --binlog-row-image=FULL --binlog-row-metadata=FULL \
  --binlog-row-value-options= --gtid-mode=ON --enforce-gtid-consistency=ON --server-id=1 \
  --default-authentication-plugin=mysql_native_password

# MySQL 8.0, the disposable server the destructive tier resets
docker run -d --name capstan-disposable -p 127.0.0.1:33061:3306 \
  -e MYSQL_ROOT_PASSWORD=probe -e MYSQL_DATABASE=probe_db mysql:8.0 \
  --binlog-format=ROW --binlog-row-image=FULL --binlog-row-metadata=FULL \
  --binlog-row-value-options= --gtid-mode=ON --enforce-gtid-consistency=ON --server-id=179 \
  --default-authentication-plugin=mysql_native_password
until docker exec -e MYSQL_PWD=probe capstan-disposable mysql -h127.0.0.1 -uroot \
  -e 'CREATE DATABASE IF NOT EXISTS capstan_disposable' 2>/dev/null; do sleep 2; done
export CAPSTAN_DISPOSABLE_MYSQL_PORT=33061
```

For MySQL 8.4, run the first command with `mysql:8.4`, port `15401` and `--mysql-native-password=ON`
in place of `--default-authentication-plugin=...`, then switch `root` to `mysql_native_password` as
CI's "Wait for MySQL and re-point root auth" step does. Any MySQL 8.0 or 8.4 server with these flags,
credentials and init script works; Docker is one way to run them.

Remove the servers when you are done: `docker rm -fv mysql-cdc-probe capstan-disposable`.

### Ports and credentials

Copy `.env.example` to `.env` (ignored by git). `config/runtime.exs` loads it with Dotenvy, and a
real environment variable overrides any value in it. `MYSQL_PORT_80` and `MYSQL_PORT_84` must match
the servers' published ports. The credentials are throwaway test values; never put a real password
in `.env`.

The TLS handshake test reads the 8.0 server's CA from `CAPSTAN_SUBSTRATE_CA_FILE`, or from the
`mysql-cdc-probe` container when that variable is unset.

### The disposable server

The destructive tier purges binary logs and changes server settings, so it runs only against a server
marked as disposable. The suite refuses to reset a server unless it is MySQL 8.0, has a
`capstan_disposable` schema, and is neither of the shared servers by port or `@@server_uuid`. Each
destructive test takes a server-wide lock, so two runs against one server take turns.

## Test tiers

| Command | Runs | Needs |
| --- | --- | --- |
| `mix test` | unit and conformance tests | nothing |
| `mix test --only live` | protocol and snapshot tests against a real server | the shared 8.0 server |
| `mix test --only integration` | end-to-end pipeline tests (restart, effectively-once delivery, halts) | the shared 8.0 server |
| `mix test --only disposable_mysql` | binlog purge, compression, `PARTIAL_JSON`, the disposable guard | the disposable server and `CAPSTAN_DISPOSABLE_MYSQL_PORT` |
| `mix test --only aurora_sim` | Aurora failover behavior against the local simulator | the simulator stack, below |
| `mix test --only aurora_mysql` | the same contract against a real Aurora MySQL version 3 cluster | a cluster and the `AURORA_MYSQL_*` variables in `.env.example` |

`--only live` plants transactions under made-up source UUIDs. Run `--only integration` against a
fresh server if GTID-sensitive assertions fail after a `live` run on the same server.

### The Aurora failover simulator

Three MySQL 8.0 servers (a writer, a promotable replica and a reader with the binary log off) sit
behind an HAProxy endpoint that the tests switch between them:

```shell
docker compose -f scripts/aurora-sim/docker-compose.yml up -d --wait
mix test --only aurora_sim
docker compose -f scripts/aurora-sim/docker-compose.yml down -v
```

It reproduces the wire behavior of a failover. It does not reproduce Aurora's own parameter groups
or its single cluster-wide `@@server_uuid`; ADR-0013 records those.

## What a change includes

- **Tests.** A fix starts with a test that fails without it. A fail-closed rule gets a test that
  breaks the protected condition (a tampered CRC byte, a purged range, a foreign `table_id`) and
  expects the halt. Decoder tests use real captured bytes, never hand-built ones.
- **Value-free errors.** No row value, statement text or password in an error, log line or telemetry
  event. Column names stay strings; never convert them to atoms.
- **Checks.** CI runs `mix compile --warnings-as-errors`, `mix format --check-formatted`,
  `mix credo --strict`, `mix dialyzer`, every test tier above except `aurora_mysql`, the coverage
  threshold, the reference example, `mix hex.audit`, `mix deps.audit` and
  `mix docs --warnings-as-errors`. `mix quality` runs format, Credo and Dialyzer together.
- **Changelog.** Add an entry under `[Unreleased]` in `CHANGELOG.md` for any change in behavior,
  public contract or dependency.
- **Documentation.** Guides live in `documentation/` and follow the layout in `mix.exs`; a new page
  joins the `extras` list there and the file lists in `mix.exs` `package/0` and
  `.github/hex-packages.json`.

## Pull requests

Open pull requests against `main`. A maintainer runs CI on the change and lands it once CI passes.

## Releases

After landing the release commit, a Baselabs organization admin authorized by
[`publish.yml`](.github/workflows/publish.yml) runs `scripts/release <release_commit>` with the full
SHA. The command uses Python 3.11 or newer and the admin's signed-in GitHub CLI. The workflow
publishes to Hex and retains the verified read-back. The command uses the admin's account to
create the annotated tag and publish the GitHub release with the changelog notes, both archives,
and `SHA256SUMS`.

Run `scripts/release <release_commit> --from-run <run_id>` to finish an existing publish run
while GitHub retains its `release-assets` artifact. Add `--check` to verify the run and assets
without creating a tag or release.

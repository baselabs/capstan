# capstan examples

Two runnable consumers for developers who want to see capstan work end to end before writing their
own sink. They are not part of the test suite; `replication_pipeline/` runs in CI as a check on the
public sink API.

## `replication_pipeline/`: a durable MySQL to MySQL replicator

One `docker compose up` starts a source MySQL, capstan as an OTP release and a destination MySQL. The
pipeline keeps an idempotent mirror, a ledger of deliveries without row values and a durable GTID
checkpoint in the destination database. Restart it mid-stream and nothing is skipped or applied twice.
See [replication_pipeline/README.md](replication_pipeline/README.md).

## `print_consumer.exs`: print changes to stdout

A short script with a sink that prints every committed row change, a checkpoint store you can seed,
and the `Capstan.start_link/1` call. It streams the `capstan_example.demo` table.

### Run it

1. Start a throwaway MySQL 8.0 source with the settings capstan requires. The binary log is on by
   default in this image.

   ```sh
   docker run -d --name capstan-example-src -p 127.0.0.1:3306:3306 \
     -e MYSQL_ROOT_PASSWORD=probe -e MYSQL_DATABASE=capstan_example mysql:8.0 \
     --binlog-format=ROW --binlog-row-image=FULL --binlog-row-metadata=FULL \
     --binlog-row-value-options= --gtid-mode=ON --enforce-gtid-consistency=ON --server-id=1
   ```

2. Create the demo table:

   ```sh
   docker exec capstan-example-src mysql -uroot -pprobe -e "
     CREATE TABLE IF NOT EXISTS capstan_example.demo (id INT PRIMARY KEY, name VARCHAR(50), qty INT) ENGINE=InnoDB;"
   ```

3. From the repository root, start the consumer from the source's current position, so it does not
   replay retained history:

   ```sh
   export SOURCE_PORT=3306 SOURCE_USER=root SOURCE_PASSWORD=probe
   START_GTID=$(docker exec capstan-example-src mysql -uroot -pprobe -N -e "SELECT @@global.gtid_executed" | tr -d '\n') \
     mix run examples/print_consumer.exs
   ```

   Without `START_GTID` the consumer replays all retained history; if the server has purged any of
   it, capstan halts `:data_gap`.

4. In another terminal, change some rows:

   ```sh
   docker exec capstan-example-src mysql -uroot -pprobe -e "
     INSERT INTO capstan_example.demo (id, name, qty) VALUES (1, 'widget', 10);
     UPDATE capstan_example.demo SET qty = 20 WHERE id = 1;
     DELETE FROM capstan_example.demo WHERE id = 1;"
   ```

   The consumer prints:

   ```
     insert capstan_example.demo: %{"id" => 1, "name" => "widget", "qty" => 10}
   [txn <uuid>:781] committed
     update capstan_example.demo: %{... "qty" => 10} -> %{... "qty" => 20}
   [txn <uuid>:782] committed
     delete capstan_example.demo: %{... "qty" => 20}
   [txn <uuid>:783] committed
   ```

Press `Ctrl-C` twice to stop, and remove the source with `docker rm -f capstan-example-src`.

### Point it at your own source

Set `SOURCE_HOST`, `SOURCE_PORT`, `SOURCE_USER` and `SOURCE_PASSWORD`. The script connects without
TLS; for a real source, change three things:

- Turn on TLS with `ssl_opts: [cacertfile: ...]`; see
  [Connect over TLS](../documentation/how-to/connect-over-tls.md).
- Replace `ExampleStore`, which forgets the checkpoint on exit, with a durable store that implements
  `start_link/1`, `read/1` and `write/2`.
- Replace the printing sink with one that applies each change idempotently, keyed on the primary key.

[Write an idempotent sink](../documentation/how-to/write-an-idempotent-sink.md) shows both.

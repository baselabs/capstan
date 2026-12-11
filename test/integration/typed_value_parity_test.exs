defmodule Capstan.Integration.TypedValueParityTest do
  use ExUnit.Case, async: false

  alias Capstan.MysqlCase
  alias Capstan.MysqlCase.{DurableSnapshotStore, SeededStore}
  alias Capstan.Protocol.Command
  alias Capstan.Snapshot.ChunkReader

  @moduletag :integration

  defmodule Sink do
    @behaviour Capstan.Sink

    @impl true
    def handle_transaction(txn) do
      send(:persistent_term.get(__MODULE__), {:streamed, Enum.to_list(txn.changes)})
      {:ok, txn.position}
    end

    @impl true
    def handle_snapshot(changes, _meta) do
      send(:persistent_term.get(__MODULE__), {:backfilled, changes})
      :ok
    end

    @impl true
    def handle_schema_change(_change, _position), do: :ok
  end

  setup do
    :persistent_term.put(Sink, self())
    on_exit(fn -> :persistent_term.erase(Sink) end)

    connection = MysqlCase.query_connection()
    table = "typed_parity_#{System.unique_integer([:positive])}"
    socket = MysqlCase.socket!(connection)

    on_exit(fn ->
      cleanup = MysqlCase.socket!(connection)
      MysqlCase.run!(cleanup, "DROP TABLE IF EXISTS #{table}")
      MysqlCase.close!(cleanup)
    end)

    run!(socket, "SET SESSION sql_mode = '', SESSION time_zone = '+00:00'")
    %{socket: socket, table: table}
  end

  test "one stored row and a NULL row reach both sink callbacks as identical typed terms", ctx do
    run!(ctx.socket, """
    CREATE TABLE #{ctx.table} (
      id INT PRIMARY KEY, tiny TINYINT, small SMALLINT, medium MEDIUMINT, big BIGINT,
      ubig BIGINT UNSIGNED, amount DECIMAL(30,5), unsigned_amount DECIMAL(7,3) UNSIGNED,
      single FLOAT, fixed_single FLOAT(12,6), dbl DOUBLE, fixed_double DOUBLE(30,15),
      subnormal DOUBLE, yr YEAR, b1 BIT(1), b9 BIT(9), b64 BIT(64),
      c CHAR(5) CHARACTER SET utf16, vc VARCHAR(15) CHARACTER SET latin1,
      b BINARY(4), vb VARBINARY(4), tb TINYBLOB, bl BLOB, mb MEDIUMBLOB, lb LONGBLOB,
      tt TINYTEXT, tx TEXT, mt MEDIUMTEXT, lt LONGTEXT,
      e ENUM('small','large'), s SET('a','b','c'), wide SET('a','b') CHARACTER SET utf16,
      g GEOMETRY, p POINT, doc JSON, d DATE, dt DATETIME(3), ts TIMESTAMP(6), t TIME(2),
      zd DATE, zdt DATETIME(4), zts TIMESTAMP(5), zy YEAR,
      derived_value INT AS (id + 1) VIRTUAL
    ) ENGINE=InnoDB
    """)

    stream = start_pipeline(ctx)
    run!(ctx.socket, insert_sql(ctx.table))
    changes = receive_changes(:streamed)
    MysqlCase.stop_pipeline(stream)

    snapshot = start_pipeline(ctx, snapshot: snapshot_opts(ctx.table))
    backfill = receive_changes(:backfilled)
    MysqlCase.stop_pipeline(snapshot)

    stream_records = records(changes, :insert)
    snapshot_records = records(backfill, :snapshot)

    assert map_size(stream_records) == 2 and map_size(snapshot_records) == 2,
           "expected two delivered records on each path"

    Enum.each(stream_records, fn {id, stream_record} ->
      snap_record = Map.fetch!(snapshot_records, id)

      assert MapSet.new(Map.keys(stream_record)) == MapSet.new(Map.keys(snap_record)),
             "different columns reached the two sink callbacks"

      Enum.each(stream_record, fn {column, value} ->
        exact!(snap_record[column], value, column)
      end)
    end)

    positive = Map.fetch!(stream_records, 1)

    expected = %{
      "single" => 0.10000000149011612,
      "amount" => Decimal.new("-1234567890123456789012345.12000"),
      "ubig" => 18_446_744_073_709_551_615,
      "b9" => <<257::9>>,
      "b" => <<0, 1, 0, 0>>,
      "wide" => <<0, ?a, 0, ?,, 0, ?b>>,
      "ts" => ~U[2026-05-08 09:10:11.123456Z],
      "zd" => :zero_date,
      "zdt" => :zero_datetime,
      "zts" => :zero_datetime,
      "zy" => 0,
      "derived_value" => 2
    }

    Enum.each(expected, fn {column, value} -> exact!(positive[column], value, column) end)

    assert stream_records[2]
           |> Map.drop(~w(id derived_value))
           |> Enum.all?(fn {_column, value} -> is_nil(value) end),
           "SQL NULL changed shape"
  end

  test "the stream and snapshot both refuse unrepresentable values", ctx do
    test_cases = [
      {"DATE", "'2026-00-08'", {:invalid_date, :invalid_date}},
      {"DATETIME(3)", "'0000-00-00 00:00:00.123'", {:invalid_datetime, :invalid_date}},
      {"TIME(6)", "'-00:00:00.000001'", {:invalid_time, :invalid_time}},
      {"TIME(2)", "'24:00:00.00'", {:invalid_time, :invalid_time}},
      {"JSON", "JSON_ARRAY(CAST(0.123456789012345678901 AS DECIMAL(23,21)))",
       :json_number_out_of_range}
    ]

    {:ok, query} = Capstan.Query.establish(connection: MysqlCase.pipeline_connection())
    on_exit(fn -> Capstan.Query.close(query) end)

    for {type, literal, detail} <- test_cases do
      run!(ctx.socket, "DROP TABLE IF EXISTS #{ctx.table}")
      run!(ctx.socket, "CREATE TABLE #{ctx.table} (id INT PRIMARY KEY, v #{type})")

      stream = start_pipeline(ctx)
      monitor = Process.monitor(MysqlCase.assembler_pid(stream))
      run!(ctx.socket, "INSERT INTO #{ctx.table} VALUES (1, #{literal})")

      assert_receive {:DOWN, ^monitor, :process, _,
                      {:shutdown,
                       {:halt, {:assembler_error, {:unsupported_column_type, %{reason: ^detail}}}}}},
                     20_000

      refute_received {:streamed, _}
      MysqlCase.stop_pipeline(stream)

      {:ok, reader} = ChunkReader.open(query, {"probe_db", ctx.table})

      assert match?(
               {:error, {:unsupported_column_type, %{reason: ^detail}}},
               ChunkReader.read_chunk(reader, :start)
             ),
             "snapshot failed to refuse an unrepresentable #{type} value"
    end
  end

  defp insert_sql(table) do
    """
    INSERT INTO #{table} (
      id, tiny, small, medium, big, ubig, amount, unsigned_amount,
      single, fixed_single, dbl, fixed_double, subnormal, yr, b1, b9, b64,
      c, vc, b, vb, tb, bl, mb, lb, tt, tx, mt, lt, e, s, wide, g, p, doc,
      d, dt, ts, t, zd, zdt, zts, zy
    ) VALUES (
      1, -128, -32768, -8388608, -9223372036854775808, 18446744073709551615,
      -1234567890123456789012345.12000, 0.010, 0.1, -1.234567,
      1.7976931348623157e308, 0.100000000000003, 5e-324, 2155, b'1', b'100000001',
      X'FFFFFFFFFFFFFFFF', 'é  ', 'é ', X'0001', X'000100', X'FF', X'FE', X'FD', X'FC',
      'tiny', 'text', 'medium', 'long', 'large', 'a,c', 'a,b',
      ST_GeomFromText('LINESTRING(1 2,3 4)'), ST_GeomFromText('POINT(1 2)'),
      JSON_OBJECT('types', JSON_ARRAY(true, null, -7, 1e0, 5e-324, 1.7976931348623157e308,
        CAST(42.125 AS DECIMAL(8,3)),
        CAST('2026-05-08' AS DATE), CAST('-25:30:45.1234' AS TIME(4)),
        CAST(REPEAT(CHAR(1), 80) AS BINARY))),
      '1000-01-01', '9999-12-31 23:59:59.999', '2026-05-08 09:10:11.123456', '23:59:59.99',
      '0000-00-00', '0000-00-00 00:00:00.0000', '0000-00-00 00:00:00.00000', 0
    ), (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL)
    """
  end

  defp start_pipeline(ctx, opts \\ []) do
    defaults = [
      connection: MysqlCase.pipeline_connection(),
      server_id: MysqlCase.unique_server_id(),
      sink: Sink,
      checkpoint_store: [
        module: SeededStore,
        options: [gtid_set: MysqlCase.read_gtid_executed!(ctx.socket)]
      ],
      tables: [{"probe_db", ctx.table}]
    ]

    {:ok, supervisor} = Capstan.start_link(Keyword.merge(defaults, opts))
    on_exit(fn -> MysqlCase.stop_pipeline(supervisor) end)
    supervisor
  end

  defp snapshot_opts(table) do
    [
      tables: [{"probe_db", table}],
      store: [
        module: DurableSnapshotStore,
        options: [table: DurableSnapshotStore.new_table(), key: table]
      ]
    ]
  end

  defp receive_changes(source) do
    receive do
      {^source, changes} -> changes
    after
      20_000 -> flunk("timed out waiting for #{source} delivery")
    end
  end

  defp records(changes, expected_op) do
    Map.new(changes, fn
      %Capstan.Change{op: ^expected_op, record: record} -> {Map.fetch!(record, "id"), record}
      _ -> flunk("unexpected operation delivered")
    end)
  end

  defp exact!(actual, expected, column) do
    unless actual === expected, do: flunk("value mismatch for #{column}")
  end

  defp run!(socket, sql) do
    case Command.query(socket, sql) do
      :ok -> :ok
      {:error, {:query_error, code}} -> flunk("MySQL rejected test setup with code #{code}")
      _ -> flunk("MySQL did not acknowledge test setup")
    end
  end
end

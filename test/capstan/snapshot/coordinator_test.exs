defmodule Capstan.Snapshot.CoordinatorTest.StubReader do
  @moduledoc false
  # A stubbed `Capstan.Snapshot.ChunkReader` whose behaviour is scripted IN the reader handle:
  # the handle is `%{script: [step, ...]}` and each `read_chunk/2` pops the head. This lets a
  # unit test drive the coordinator's advance gate without a live MySQL query connection while
  # the REAL `CursorGate`/`PrimaryKey`/`SnapshotStore.InMemory` do their real work.
  #
  #   * `{:chunk, %Chunk{}, final?}` -> `{:ok, chunk, final?, next_reader}`
  #   * `:done`                       -> `{:done, next_reader}`
  #   * `{:error, reason}`            -> `{:error, reason}`
  # The next-reader state PRESERVES the handle's other keys (a real ChunkReader is a struct
  # update keeping pk_types/charsets/collations — the coordinator's weight resolution reads
  # them from the CURRENT reader, so a stub that dropped them would stop resolving mid-test).
  def read_chunk(%{script: [step | rest]} = reader, _cursor) do
    next = %{reader | script: rest}

    case step do
      {:chunk, chunk, final?} -> {:ok, chunk, final?, next}
      :done -> {:done, next}
      {:error, reason} -> {:error, reason}
    end
  end

  def read_chunk(%{script: []} = reader, _cursor), do: {:done, reader}
end

defmodule Capstan.Snapshot.CoordinatorTest.RecordingSink do
  @moduledoc false
  # The REAL (downstream) sink the coordinator forwards to / emits chunks through. Records each
  # callback to a `report_to` pid and returns a configured result. Config lives in
  # `:persistent_term` (the tests are `async: false`, so there is exactly one live config), and
  # the sink runs inside the coordinator process, so a pid-carrying argument is not available.
  @behaviour Capstan.Sink

  @key {__MODULE__, :config}

  def configure(config), do: :persistent_term.put(@key, Map.new(config))
  def clear, do: :persistent_term.erase(@key)
  defp config, do: :persistent_term.get(@key)

  @impl Capstan.Sink
  def handle_transaction(txn) do
    cfg = config()
    send(cfg.report_to, {:handle_transaction, txn})
    Map.get(cfg, :on_transaction, fn t -> {:ok, t.position} end).(txn)
  end

  @impl Capstan.Sink
  def handle_schema_change(schema_change, position) do
    cfg = config()
    send(cfg.report_to, {:handle_schema_change, schema_change, position})
    Map.get(cfg, :on_schema_change, fn _sc, _pos -> :ok end).(schema_change, position)
  end

  @impl Capstan.Sink
  def handle_snapshot(changes, meta) do
    cfg = config()
    send(cfg.report_to, {:handle_snapshot, changes, meta})
    Map.get(cfg, :on_snapshot, fn _changes, _meta -> :ok end).(changes, meta)
  end
end

defmodule Capstan.Snapshot.CoordinatorTest.ReportingStore do
  @moduledoc false
  # A `Capstan.SnapshotStore` that REPORTS every `write/2` to a pid before persisting — the
  # emit-before-persist ordering proof (tripwire 16). Backed by an `Agent`.
  @behaviour Capstan.SnapshotStore

  def start_link(report_to), do: Agent.start_link(fn -> %{report_to: report_to, state: nil} end)

  @impl Capstan.SnapshotStore
  def read(agent), do: {:ok, Agent.get(agent, & &1.state)}

  @impl Capstan.SnapshotStore
  def write(agent, state) do
    send(Agent.get(agent, & &1.report_to), {:store_write, state})
    Agent.update(agent, &%{&1 | state: state})
    :ok
  end
end

defmodule Capstan.Snapshot.CoordinatorTest.GatedStore do
  @moduledoc false
  # A `Capstan.SnapshotStore` whose `write/2` BLOCKS after announcing itself — so a test can
  # kill the coordinator in the exact window between the sink's `handle_snapshot` `{:ok}` and
  # the durable cursor persist (tripwire 16, the at-least-once crash boundary). Because the
  # write is killed before it reaches `Agent.update`, the durable state stays un-advanced.
  @behaviour Capstan.SnapshotStore

  def start_link(gate), do: Agent.start_link(fn -> %{gate: gate, state: nil} end)
  def durable(agent), do: Agent.get(agent, & &1.state)

  @impl Capstan.SnapshotStore
  def read(agent), do: {:ok, Agent.get(agent, & &1.state)}

  @impl Capstan.SnapshotStore
  def write(agent, state) do
    send(Agent.get(agent, & &1.gate), {:write_reached, self()})

    receive do
      :proceed ->
        Agent.update(agent, &%{&1 | state: state})
        :ok
    after
      5000 -> :ok
    end
  end
end

defmodule Capstan.Snapshot.CoordinatorTest.CountingFaultyStore do
  @moduledoc false
  # A `Capstan.SnapshotStore` whose `write/2` fails a configured number of times (or `:always`),
  # COUNTING every attempt — the store-write RETRY-BUDGET proof (design § Preconditions: a store
  # fault is budgeted, then halts). `fail_until: n` fails attempts 1..n then succeeds; `:always`
  # never succeeds. Backed by an `Agent`.
  @behaviour Capstan.SnapshotStore

  def start_link(opts),
    do: Agent.start_link(fn -> Map.merge(%{count: 0, state: nil}, Map.new(opts)) end)

  def count(agent), do: Agent.get(agent, & &1.count)

  @impl Capstan.SnapshotStore
  def read(agent), do: {:ok, Agent.get(agent, & &1.state)}

  @impl Capstan.SnapshotStore
  def write(agent, state) do
    n = Agent.get_and_update(agent, fn s -> {s.count + 1, %{s | count: s.count + 1}} end)
    fail_until = Agent.get(agent, & &1.fail_until)

    if fail_until == :always or n <= fail_until do
      {:error, Agent.get(agent, &Map.get(&1, :error_reason, :store_blip))}
    else
      Agent.update(agent, &%{&1 | state: state})
      :ok
    end
  end
end

defmodule Capstan.Snapshot.CoordinatorTest.StubWeightResolver do
  @moduledoc false
  # A stubbed `PrimaryKey.resolve_weights/4` (the ADR-0012 stream-side collation oracle) —
  # the injectable seam that lets the coordinator's weight-resolution behavior be unit-proven
  # without a live query connection, exactly as `chunk_reader` is injectable. Config lives in
  # `:persistent_term` (the tests are `async: false`):
  #
  #   * `:weights` — `%{raw => weight}` returned for the requested raws
  #   * `:fault`   — `nil` | `:always` | `n` (fail n calls, then succeed)
  #   * every call RECORDS `{charset, collation, raws}` for call-count/argument assertions
  @key {__MODULE__, :config}

  def configure(config), do: :persistent_term.put(@key, Map.new(config))
  def clear, do: :persistent_term.erase(@key)
  def reset_calls, do: :persistent_term.put({__MODULE__, :calls}, [])
  def calls, do: :persistent_term.get({__MODULE__, :calls}, [])

  defp record(call), do: :persistent_term.put({__MODULE__, :calls}, [call | calls()])

  def resolve_weights(_query, charset, collation, raws) do
    record({charset, collation, raws})
    cfg = :persistent_term.get(@key, %{})

    n = length(calls())

    if Map.get(cfg, :fault) == :always or (is_integer(Map.get(cfg, :fault)) and n <= cfg.fault) do
      {:error, :weight_blip}
    else
      weights = Map.get(cfg, :weights, %{})
      {:ok, Map.new(raws, fn raw -> {raw, Map.fetch!(weights, raw)} end)}
    end
  end
end

defmodule Capstan.Snapshot.CoordinatorTest.BlockingReader do
  @moduledoc false
  # A stubbed ChunkReader whose FIRST `read_chunk/2` BLOCKS (announcing itself, then waiting for
  # `:proceed`) — so a test can hold the coordinator inside a synchronous chunk read while a
  # concurrent `handle_transaction` sink call is dispatched (review F1: the assembler→coordinator
  # call must be `:infinity`, or a slow read times it out and tears the backfill down).
  def read_chunk(%{notify: notify}, _cursor) do
    send(notify, {:reader_entered, self()})

    receive do
      :proceed -> {:done, %{notify: notify, done: true}}
    after
      # Long enough that the read stays blocked PAST the default 5 s GenServer.call timeout — the
      # test releases it with :proceed, so this only bounds a stuck test (never auto-completes early).
      8_000 -> {:done, %{notify: notify, done: true}}
    end
  end

  def read_chunk(%{done: true} = reader, _cursor), do: {:done, reader}
end

defmodule Capstan.Snapshot.CoordinatorTest do
  @moduledoc """
  Task 8 (C2) — `Capstan.Snapshot.Coordinator`, the sink-interposing GenServer that runs the
  cursor-gate, buffers one chunk, runs the advance gate, emits via `handle_snapshot/2`, and
  propagates fail-closed halts. Unit tests with a STUBBED `ChunkReader` + REAL
  `CursorGate`/`PrimaryKey`/`SnapshotStore.InMemory`, pinning the named tripwires.
  """
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Capstan.Change
  alias Capstan.Position
  alias Capstan.SchemaChange
  alias Capstan.SnapshotStore
  alias Capstan.Transaction

  alias Capstan.Snapshot.{Chunk, Coordinator, State}

  alias Capstan.Snapshot.CoordinatorTest.{
    CountingFaultyStore,
    GatedStore,
    RecordingSink,
    ReportingStore,
    StubReader,
    StubWeightResolver
  }

  @uuid "3e11fa47-71ca-11e1-9e33-c80aa9429562"
  @p0 "#{@uuid}:1-100"
  @in_memory SnapshotStore.InMemory

  # String-PK fixtures (ADR-0012): live-probed utf8mb4_0900_ai_ci weights
  # ('a' -> 1C47, 'Z' -> 1F21, 'zed' -> 1F31) and the coordinator's injectable resolver.
  # (Module attributes are order-sensitive — these live BEFORE their first use.)
  @w_a <<0x1C, 0x47>>
  @w_z <<0x1F, 0x21>>
  @w_zed <<0x1F, 0x31>>
  @charset "utf8mb4"
  @collation "utf8mb4_0900_ai_ci"
  @stub_weights %{"a" => @w_a, "Z" => @w_z, "zed" => @w_zed}
  @sentinel "sentinel-cursor-raw"

  setup do
    RecordingSink.configure(report_to: self())
    on_exit(&RecordingSink.clear/0)
    :ok
  end

  ## ===========================================================================
  ## handle_transaction/1 — string-PK weight resolution (ADR-0012)
  ##
  ## The coordinator resolves the collation WEIGHTS for an active string-PK table's streamed
  ## raws (batched, COLLATE-pinned, over the readers' shared query connection) BEFORE gating,
  ## with a bounded cache; a resolution fault is budgeted then halts fail-closed; and a resume
  ## RECOMPUTES the dual cursor's `.weight` half from `.raw` (a server upgrade between run and
  ## resume could change weight forms — both halves must be same-server).
  ## ===========================================================================

  describe "handle_transaction/1 — string-PK weight resolution (ADR-0012)" do
    setup do
      StubWeightResolver.configure(weights: @stub_weights)
      StubWeightResolver.reset_calls()
      on_exit(fn -> StubWeightResolver.clear() end)
    end

    test "gates by the RESOLVED weight: 'a' (byte-greater, collation-less) forwards at cursor 'Z'" do
      _coord = string_gate_coordinator(%{raw: "Z", weight: @w_z})

      t = txn([s_insert("a"), s_insert("zed")])

      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, forwarded}
      assert Enum.map(forwarded.changes, & &1.record["code"]) == ["a"]

      # The resolver saw the raws under the column's charset + collation (the pin). The
      # bootstrap recompute of the dual cursor (pk_cursor + delivered_pk) recorded two ["Z"]
      # calls first; the GATE call carries the txn's raws.
      [{@charset, @collation, ["Z"]}, {@charset, @collation, ["Z"]}, {@charset, @collation, raws}] =
        Enum.reverse(StubWeightResolver.calls())

      assert Enum.sort(raws) == ["a", "zed"]
    end

    test "the :start cursor resolves NO weights (the bootstrap-window short-circuit)" do
      _coord = string_gate_coordinator(:start)

      assert Coordinator.handle_transaction(txn([s_insert("a")])) == {:ok, pos()}
      assert StubWeightResolver.calls() == []
    end

    test "a PK-changing UPDATE resolves weights even at :start (the split's k_old/k_new compare needs them)" do
      _coord = string_gate_coordinator(:start)

      assert Coordinator.handle_transaction(txn([s_update("Z", "a")])) == {:ok, pos()}

      assert [{@charset, @collation, raws}] = Enum.reverse(StubWeightResolver.calls())
      assert Enum.sort(raws) == ["Z", "a"]
    end

    test "RESUME recomputes a delivered_pk dual even when pk_cursor is :start (F1 first-chunk window — span finding O1)" do
      # The F1 crash window on chunk ONE persists delivered_pk = dual while pk_cursor is
      # still :start. The recompute must widen to that shape (a filter keyed only on
      # pk_cursor leaves the delivered weight stale — the delete threshold would compare
      # old-form weights against fresh keys, exactly what ADR-0012's recompute prevents).
      tampered_delivered = %{raw: "Z", weight: <<0x00, 0x01>>}

      _coord =
        start_coordinator(
          store_backed(),
          snap_state(%{table() => string_table(:start, false, tampered_delivered)}),
          readers: %{table() => string_reader()},
          weight_resolver: StubWeightResolver
        )

      # A streamed delete of an already-delivered key gates on delivered_pk in WEIGHT
      # space: recomputed (w_z) → 'a' (w_a < w_z) FORWARDS; under the tampered weight it
      # would suppress (a permanent phantom). The handle_transaction call also flushes
      # handle_continue, so the recompute has run by the assert.
      change = s_delete("a")
      assert Coordinator.handle_transaction(txn([change])) == {:ok, pos()}
      assert_receive {:handle_transaction, forwarded}
      assert forwarded.changes == [change]

      # And the recompute actually resolved the DELIVERED raw at bootstrap (the gate then
      # resolves the streamed delete's own key — delivered != :start is a real threshold).
      assert [{@charset, @collation, ["Z"]}, {@charset, @collation, ["a"]}] =
               Enum.reverse(StubWeightResolver.calls())
    end

    test "the cache collapses a repeated raw across transactions (one resolution per distinct key)" do
      _coord = string_gate_coordinator(%{raw: "Z", weight: @w_z})

      assert Coordinator.handle_transaction(txn([s_insert("a")])) == {:ok, pos()}
      assert Coordinator.handle_transaction(txn([s_insert("a")])) == {:ok, pos()}

      # Two bootstrap recompute calls (pk_cursor + delivered_pk, both "Z") + exactly ONE
      # gate resolution for the repeated "a" — the second txn hit the cache.
      gate_calls = StubWeightResolver.calls() |> Enum.reverse() |> Enum.drop(2)
      assert [{@charset, @collation, ["a"]}] = gate_calls
    end

    test "a resolution fault is budgeted, then halts :snapshot_pk_weight_failed fail-closed" do
      # A :start cursor (no bootstrap recompute) + a PK-changing UPDATE (resolution is needed
      # even at :start) — the fault lands deterministically on the GATE path.
      StubWeightResolver.configure(%{weights: @stub_weights, fault: :always})

      _coord =
        start_coordinator(store_backed(), snap_state(%{table() => string_table(:start)}),
          readers: %{table() => string_reader()},
          weight_resolver: StubWeightResolver,
          max_retries: 2
        )

      assert Coordinator.handle_transaction(txn([s_update("Z", "a")])) ==
               {:error, :snapshot_pk_weight_failed}

      assert_receive {:capstan_halt, :snapshot_pk_weight_failed}
      # Budget: max_retries 2 ⇒ 3 resolution attempts.
      assert length(StubWeightResolver.calls()) == 3
    end

    test "a value-free halt — no raw value rides the halt reason or a log" do
      # The sentinel raw would leak through a naive error/inspect path. (:start cursor + an
      # UPDATE — the fault lands on the gate path, not a bootstrap recompute.)
      StubWeightResolver.configure(%{
        weights: Map.put(@stub_weights, @sentinel, @w_a),
        fault: :always
      })

      _coord =
        start_coordinator(store_backed(), snap_state(%{table() => string_table(:start)}),
          readers: %{table() => string_reader()},
          weight_resolver: StubWeightResolver,
          max_retries: 0
        )

      {result, log} =
        with_log(fn -> Coordinator.handle_transaction(txn([s_update(@sentinel, "a")])) end)

      assert {:error, :snapshot_pk_weight_failed} = result
      refute log =~ @sentinel
    end

    test "RESUME recomputes the dual cursor's .weight from .raw (a tampered weight is replaced)" do
      # A tampered/stale .weight (as a server-version form change would produce): the gate
      # must use the RECOMPUTED weight for the same .raw. Recompute makes 'Z' → w_z; a change
      # to 'a' (w_a < w_z) then FORWARDS. Under the tampered weight (<<0x00>>) 'a' would
      # suppress — the forwarded change proves the recompute actually ran.
      tampered = %{raw: "Z", weight: <<0x00, 0x01>>}

      _coord =
        start_coordinator(store_backed(), snap_state(%{table() => string_table(tampered)}),
          readers: %{table() => string_reader()},
          weight_resolver: StubWeightResolver
        )

      # The handle_transaction call SYNC with the coordinator also flushes handle_continue —
      # assert the recompute AFTER it: two calls (pk_cursor + delivered_pk), both the raw "Z".
      change = s_insert("a")
      assert Coordinator.handle_transaction(txn([change])) == {:ok, pos()}

      [
        {@charset, @collation, ["Z"]},
        {@charset, @collation, ["Z"]},
        {@charset, @collation, ["a"]}
      ] =
        Enum.reverse(StubWeightResolver.calls())

      # The gate used the RECOMPUTED weight (w_z): 'a' (w_a < w_z) FORWARDED — under the
      # tampered weight (<<0x00, 0x01>>) 'a' would have suppressed.
      assert_receive {:handle_transaction, forwarded}
      assert forwarded.changes == [change]
    end
  end

  ## ===========================================================================
  ## handle_transaction/1 — the cursor-gate
  ## ===========================================================================

  describe "handle_transaction/1 — the cursor-gate (tripwire 4)" do
    test "forwards ONLY the surviving subset (k <= cursor) to the real sink" do
      _coord = gate_coordinator(10)
      t = txn([insert(5), insert(15), delete(8), delete(20)])

      # 5,8 <= 10 forward; 15,20 > 10 suppress.
      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, forwarded}
      assert forwarded.changes == [insert(5), delete(8)]
      assert forwarded.position == t.position
      assert forwarded.gtid == t.gtid
    end

    test "a fully-suppressed txn returns {:ok, position} WITHOUT calling the real sink (no deadlock)" do
      # Every change is > cursor, so the surviving subset is empty. The coordinator must NOT
      # call the real sink (a zero-change forward), and must still return the txn's position so
      # the AssemblerServer advances the watermark — otherwise a fully-suppressed run stalls the
      # advance gate forever (deadlock). RED: returning {:error, _} or an empty forward.
      _coord = gate_coordinator(10)
      t = txn([insert(15), insert(20), delete(30)])

      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      refute_received {:handle_transaction, _}
    end

    test "DELETE during backfill (tripwire 9): a > cursor delete is suppressed; a <= cursor delete streams" do
      coord = gate_coordinator(10)

      # > cursor: suppressed (its <= G delete already removed the row from the chunk -> no phantom).
      assert Coordinator.handle_transaction(txn([delete(15)])) == {:ok, pos()}
      refute_received {:handle_transaction, _}

      # <= cursor: streamed (the row was in an already-emitted chunk; the stream now deletes it).
      assert Process.alive?(coord)
      t = txn([delete(5)])
      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, forwarded}
      assert forwarded.changes == [delete(5)]
    end

    test "a change on a NON-snapshot table passes through unchanged" do
      _coord = gate_coordinator(10)
      foreign = foreign_insert(99_999)
      # foreign passes through; insert(15) is suppressed on the snapshot table.
      t = txn([foreign, insert(15)])

      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, forwarded}
      assert forwarded.changes == [foreign]
    end

    test "a change on a DONE snapshot table passes through (the stream is authoritative)" do
      # cursor 5, done? true -> a change at id 9_999 (> cursor) is NOT suppressed.
      _coord =
        start_coordinator(store_backed(), snap_state(%{table() => int_table(5, true)}),
          readers: %{},
          table_order: []
        )

      big = insert(9_999)
      t = txn([big])
      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, forwarded}
      assert forwarded.changes == [big]
    end
  end

  describe "handle_transaction/1 — PK-changing UPDATE straddle (tripwire 17)" do
    test "sub-case (a): k_old <= cursor < k_new -> forward delete(k_old), suppress upsert(k_new)" do
      _coord = gate_coordinator(10)
      t = txn([pk_update(5, 15)])

      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, forwarded}

      assert forwarded.changes == [
               %Change{
                 op: :delete,
                 schema: "s",
                 table: "t",
                 record: nil,
                 old_record: %{"id" => 5}
               }
             ]
    end

    test "sub-case (b): k_new <= cursor < k_old -> suppress delete(k_old), forward upsert(k_new)" do
      _coord = gate_coordinator(10)
      t = txn([pk_update(15, 5)])

      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, forwarded}

      assert forwarded.changes == [
               %Change{
                 op: :insert,
                 schema: "s",
                 table: "t",
                 record: %{"id" => 5},
                 old_record: nil
               }
             ]
    end
  end

  describe "the coordinator IS the AssemblerServer's registered sink" do
    test "name-registered so the module-sink dispatch (`state.sink.handle_transaction/1`) reaches it" do
      coord = gate_coordinator(10)
      assert Process.whereis(Coordinator) == coord

      # The exact call the AssemblerServer makes on its `state.sink` MODULE.
      t = txn([insert(5)])
      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, _}
    end
  end

  ## ===========================================================================
  ## handle_schema_change/2
  ## ===========================================================================

  describe "handle_schema_change/2" do
    for {description, kind, objects} <- [
          {"DROP TABLE other, t", :drop_table, [{"s", "other"}, {"s", "t"}]},
          {"RENAME TABLE other TO old, t TO other, old TO t", :rename_table,
           [{"s", "other"}, {"s", "old"}, {"s", "t"}, {"s", "other"}, {"s", "old"}, {"s", "t"}]},
          {"DROP DATABASE s", :drop_database, :unknown},
          {"unclassified DDL", :unknown, :unknown},
          {"case-variant table", :drop_table, [{"S", "T"}]},
          {"ambiguous identifier casing", :drop_table, [{"s", "Ṫ"}]}
        ] do
      {schema, table} =
        case objects do
          [first | _] -> first
          :unknown -> {nil, nil}
        end

      test "#{description} halts before forwarding drift to the sink" do
        attach_telemetry([[:capstan, :snapshot, :halt]])
        coord = gate_coordinator(10)
        ref = Process.monitor(coord)

        sc = %SchemaChange{
          schema: unquote(schema),
          table: unquote(table),
          kind: unquote(kind),
          gtid: "#{@uuid}:200",
          objects: unquote(Macro.escape(objects))
        }

        assert Coordinator.handle_schema_change(sc, pos()) == {:error, :snapshot_schema_drifted}
        refute_received {:handle_schema_change, _, _}
        assert_receive {:capstan_halt, :snapshot_schema_drifted}

        assert_receive {:DOWN, ^ref, :process, ^coord,
                        {:shutdown, {:halt, :snapshot_schema_drifted}}}
      end
    end

    test "a DDL on a snapshot-ACTIVE table halts :snapshot_schema_drifted (loud + telemetry)" do
      attach_telemetry([[:capstan, :snapshot, :halt]])
      coord = gate_coordinator(10)
      ref = Process.monitor(coord)

      sc = %SchemaChange{
        schema: "s",
        table: "t",
        kind: :alter_table,
        gtid: "#{@uuid}:200",
        objects: [table()]
      }

      assert Coordinator.handle_schema_change(sc, pos()) == {:error, :snapshot_schema_drifted}

      # Loud: the coordinator sends the SPECIFIC reason to the AssemblerServer (assembler=self()).
      assert_receive {:capstan_halt, :snapshot_schema_drifted}
      # And stops fail-closed with the pinned halt shape.
      assert_receive {:DOWN, ^ref, :process, ^coord,
                      {:shutdown, {:halt, :snapshot_schema_drifted}}}

      assert_receive {:telemetry, [:capstan, :snapshot, :halt], %{},
                      %{reason: :snapshot_schema_drifted}}
    end

    test "a DDL on a NON-snapshot table forwards to the real sink and does NOT halt" do
      coord = gate_coordinator(10)

      sc = %SchemaChange{
        schema: "other",
        table: "x",
        kind: :create_table,
        gtid: "#{@uuid}:201",
        objects: [{"other", "x"}]
      }

      assert Coordinator.handle_schema_change(sc, pos()) == :ok
      assert_receive {:handle_schema_change, ^sc, _pos}
      assert Process.alive?(coord)
    end

    test "a DDL on a completed snapshot table and an unknown DDL both reach the sink" do
      coord =
        start_coordinator(store_backed(), snap_state(%{table() => int_table(5, true)}),
          readers: %{},
          table_order: []
        )

      sc = %SchemaChange{
        schema: "s",
        table: "t",
        kind: :alter_table,
        gtid: "#{@uuid}:202",
        objects: [table()]
      }

      unknown = %SchemaChange{kind: :unknown, gtid: "#{@uuid}:203"}
      assert Coordinator.handle_schema_change(sc, pos()) == :ok
      assert_receive {:handle_schema_change, ^sc, _pos}
      assert Coordinator.handle_schema_change(unknown, pos()) == :ok
      assert_receive {:handle_schema_change, ^unknown, _pos}
      assert Process.alive?(coord)
    end

    test "a real-sink {:error, _} on a non-snapshot DDL is relayed (the AssemblerServer halts)" do
      _coord = gate_coordinator(10)

      RecordingSink.configure(
        report_to: self(),
        on_schema_change: fn _sc, _pos -> {:error, :boom} end
      )

      sc = %SchemaChange{
        schema: "other",
        table: "x",
        kind: :create_table,
        gtid: "#{@uuid}:203",
        objects: [{"other", "x"}]
      }

      assert Coordinator.handle_schema_change(sc, pos()) == {:error, :boom}
    end
  end

  ## ===========================================================================
  ## the advance gate — buffer one chunk + G; emit only once processed_set covers G
  ## ===========================================================================

  describe "the advance gate (tripwire 5)" do
    test "buffers one chunk, emits via handle_snapshot only once advance?(G), advances the cursor + persists, at most one buffered" do
      {:ok, store} = @in_memory.start_link()
      chunk1 = chunk(0, "#{@uuid}:1-5", [%{"id" => 1}, %{"id" => 2}], 2)
      chunk2 = chunk(1, "#{@uuid}:1-8", [%{"id" => 3}], 3)

      coord =
        start_coordinator({@in_memory, store}, snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, chunk1, false}, {:chunk, chunk2, true}]}}
        )

      # Bootstrap has read chunk1 but the empty processed_set does not cover G1 -> buffered, not emitted.
      assert %Chunk{seq: 0} = :sys.get_state(coord).buffered
      refute_received {:handle_snapshot, _, _}

      # A watermark covering G1 emits chunk1 (op: :snapshot, upsert semantics), advances the
      # cursor to max_pk, persists, and buffers chunk2 (whose fresh G is not yet covered).
      send(coord, {:capstan_watermark, "#{@uuid}:1-6"})
      assert_receive {:handle_snapshot, c1, m1}
      assert Enum.all?(c1, &(&1.op == :snapshot))
      assert Enum.map(c1, & &1.record) == [%{"id" => 1}, %{"id" => 2}]
      assert %{g: "#{@uuid}:1-5", final_chunk?: false, chunk_seq: 0, schema: "s", table: "t"} = m1

      # AT MOST ONE buffered: chunk2 REPLACED chunk1 (a single field, seq 1) — never accumulated.
      assert %Chunk{seq: 1} = :sys.get_state(coord).buffered
      {:ok, s1} = SnapshotStore.read(@in_memory, store)
      assert s1.tables[table()].pk_cursor == 2
      assert s1.status == :snapshotting

      # chunk2's G is NOT covered by the first watermark -> still buffered, not emitted.
      refute_received {:handle_snapshot, _, _}

      # A watermark covering G2 emits chunk2 (final), advances + marks done + completes.
      send(coord, {:capstan_watermark, "#{@uuid}:1-8"})
      assert_receive {:handle_snapshot, c2, m2}
      assert Enum.map(c2, & &1.record) == [%{"id" => 3}]
      assert %{g: "#{@uuid}:1-8", final_chunk?: true, chunk_seq: 1} = m2

      assert :sys.get_state(coord).buffered == nil
      {:ok, s2} = SnapshotStore.read(@in_memory, store)
      assert s2.tables[table()].pk_cursor == 3
      assert s2.tables[table()].done? == true
      assert s2.status == :complete
    end

    test "does NOT emit while G is uncovered — the exact ordering the gate exists for" do
      # RED anchor for tripwire 5: emitting before advance?(G) lets a <= G change be delivered by
      # BOTH the stream and the chunk.
      {:ok, store} = @in_memory.start_link()
      chunk1 = chunk(0, "#{@uuid}:1-20", [%{"id" => 1}], 1)

      coord =
        start_coordinator({@in_memory, store}, snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, chunk1, true}]}}
        )

      # A watermark that does NOT cover G (1-20) must not emit.
      send(coord, {:capstan_watermark, "#{@uuid}:1-10"})
      refute_receive {:handle_snapshot, _, _}, 200
      assert %Chunk{seq: 0} = :sys.get_state(coord).buffered
    end
  end

  ## ===========================================================================
  ## at-least-once crash boundary (tripwire 16) — emit BEFORE persist; re-emit on the window
  ## ===========================================================================

  describe "at-least-once crash boundary (tripwire 16) + F1 delete backstop" do
    test "delivered_pk persists BEFORE the emit; pk_cursor persists AFTER it" do
      # Two-step ordering (tripwire 16 + F1): (1) delivered_pk persists FIRST, before the sink emit,
      # so it survives ahead of pk_cursor across a crash; (2) the sink emit; (3) pk_cursor persists
      # AFTER, so a crash between emit and this persist re-emits (dup) rather than advancing the
      # cursor without emitting (a gap). Same-sender (coordinator) message order proves the sequence.
      {:ok, agent} = ReportingStore.start_link(self())
      chunk1 = chunk(0, "#{@uuid}:1-5", [%{"id" => 1}], 1)

      coord =
        start_coordinator({ReportingStore, agent}, snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, chunk1, true}]}}
        )

      send(coord, {:capstan_watermark, "#{@uuid}:1-6"})

      assert_receive first
      assert_receive second
      assert_receive third

      # 1) delivered_pk advanced to max_pk, pk_cursor NOT yet advanced (still :start).
      assert {:store_write, %State{tables: %{{"s", "t"} => p1}}} = first
      assert p1.delivered_pk == 1
      assert p1.pk_cursor == :start

      # 2) the sink emit STRICTLY precedes the pk_cursor persist (no gap on a crash here).
      assert match?({:handle_snapshot, _c, _m}, second),
             "expected the sink emit to precede the pk_cursor persist, got: #{inspect(second)}"

      # 3) NOW pk_cursor advances.
      assert {:store_write, %State{tables: %{{"s", "t"} => p2}}} = third
      assert p2.pk_cursor == 1
    end

    test "a kill in the emit->cursor-persist window leaves pk_cursor un-advanced but delivered_pk ahead (F1)" do
      {:ok, gate_agent} = GatedStore.start_link(self())
      chunk1 = chunk(0, "#{@uuid}:1-5", [%{"id" => 1}, %{"id" => 2}], 2)

      coord1 =
        start_coordinator({GatedStore, gate_agent}, snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, chunk1, false}]}}
        )

      ref = Process.monitor(coord1)
      send(coord1, {:capstan_watermark, "#{@uuid}:1-6"})

      # Write #1 = the DELIVERED persist (BEFORE emit) — let it through so it lands durably.
      assert_receive {:write_reached, ^coord1}
      send(coord1, :proceed)

      # The sink emit follows (bounded dup #1).
      assert_receive {:handle_snapshot, first_emit, _meta}
      assert Enum.map(first_emit, & &1.record) == [%{"id" => 1}, %{"id" => 2}]

      # Write #2 = the pk_cursor persist (AFTER emit) — now blocked in the crash window.
      assert_receive {:write_reached, ^coord1}

      # KILL in the window. Write #2 never reached Agent.update -> pk_cursor stays un-advanced.
      Process.exit(coord1, :kill)
      assert_receive {:DOWN, ^ref, :process, ^coord1, :killed}

      # The durable crash-window shape: delivered_pk advanced (write #1 landed), pk_cursor :start.
      durable = GatedStore.durable(gate_agent)
      assert durable.tables[table()].delivered_pk == 2
      assert durable.tables[table()].pk_cursor == :start

      # Restart from that durable state: re-reads from pk_cursor :start and RE-EMITS the chunk (the
      # bounded, upsert-idempotent dup). delivered_pk (== 2) survived ahead for the delete backstop.
      {:ok, store2} = @in_memory.start_link()

      coord2 =
        start_coordinator({@in_memory, store2}, durable,
          readers: %{table() => %{script: [{:chunk, chunk1, false}]}}
        )

      send(coord2, {:capstan_watermark, "#{@uuid}:1-6"})
      assert_receive {:handle_snapshot, second_emit, _meta}
      assert first_emit == second_emit
    end

    test "crash-window: a streamed delete of an already-delivered key (pk_cursor < k <= delivered_pk) is FORWARDED (F1)" do
      # The exact phantom the two-marker prevents: after a crash the durable state has delivered_pk
      # ahead of pk_cursor. A streamed DELETE of id 1 — delivered (1 <= delivered_pk 2) yet not
      # re-readable at pk_cursor (1 > :start) — MUST forward so the sink removes it; else the re-read
      # chunk (as-of a fresh G with id 1 already gone) omits it and the suppressed delete is a
      # permanent phantom. RED (delete gated on pk_cursor): 1 > :start -> suppressed -> no forward.
      buffered = chunk(0, "#{@uuid}:9000-9001", [%{"id" => 999}], 999)

      _coord =
        start_coordinator(store_backed(), snap_state(%{table() => int_table(:start, false, 2)}),
          readers: %{table() => %{script: [{:chunk, buffered, false}]}}
        )

      # Delivered key (id 1 <= delivered_pk 2): FORWARDED to sweep the crash-window phantom.
      t = txn([delete(1)])
      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, forwarded}
      assert forwarded.changes == [delete(1)]

      # Not-yet-delivered key (id 3 > delivered_pk 2): still SUPPRESSED — the threshold is exactly
      # delivered_pk, not an indiscriminate forward-all-deletes.
      assert Coordinator.handle_transaction(txn([delete(3)])) == {:ok, pos()}
      refute_received {:handle_transaction, _}
    end

    test "a durable state predating F1 (no delivered_pk key) resumes without a KeyError" do
      # Robustness (delta review): a %State{} persisted before the F1 upgrade has no delivered_pk in
      # its per-table progress. table_spec/1 falls back to pk_cursor and advance_delivered uses
      # Map.put, so a resume across the upgrade gates AND emits without a KeyError (which would
      # fail-closed-crash an otherwise-healthy backfill).
      legacy = Map.delete(int_table(5), :delivered_pk)
      chunk1 = chunk(0, "#{@uuid}:1-5", [%{"id" => 6}], 6)

      coord =
        start_coordinator(store_backed(), snap_state(%{table() => legacy}),
          readers: %{table() => %{script: [{:chunk, chunk1, true}]}}
        )

      # Gating path: a delete at k=3 (<= the pk_cursor 5 fallback) forwards without a KeyError.
      t = txn([delete(3)])
      assert Coordinator.handle_transaction(t) == {:ok, t.position}
      assert_receive {:handle_transaction, forwarded}
      assert forwarded.changes == [delete(3)]

      # Emit path: a watermark covering G emits chunk1; advance_delivered's Map.put GAINS the field.
      send(coord, {:capstan_watermark, "#{@uuid}:1-6"})
      assert_receive {:handle_snapshot, _c, _m}
      assert Process.alive?(coord)
    end
  end

  ## ===========================================================================
  ## halt propagation — symmetric with C1
  ## ===========================================================================

  describe "halt propagation" do
    test "handle_snapshot {:error, _} halts {:snapshot_sink_error, _} (loud) + value-free telemetry" do
      attach_telemetry([[:capstan, :snapshot, :halt]])
      {:ok, store} = @in_memory.start_link()
      chunk1 = chunk(0, "#{@uuid}:1-5", [%{"id" => 1}], 1)

      RecordingSink.configure(
        report_to: self(),
        on_snapshot: fn _c, _m -> {:error, :downstream_boom} end
      )

      coord =
        start_coordinator({@in_memory, store}, snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, chunk1, true}]}}
        )

      ref = Process.monitor(coord)
      send(coord, {:capstan_watermark, "#{@uuid}:1-6"})

      assert_receive {:capstan_halt, {:snapshot_sink_error, :downstream_boom}}

      assert_receive {:DOWN, ^ref, :process, ^coord,
                      {:shutdown, {:halt, {:snapshot_sink_error, :downstream_boom}}}}

      # Telemetry scrubs the compound reason to its OUTER atom (the allowlist gates keys).
      assert_receive {:telemetry, [:capstan, :snapshot, :halt], %{},
                      %{reason: :snapshot_sink_error}}
    end

    test "a raise in emit is scrubbed value-free {:snapshot_processing_crashed, %Error{}} — NO sentinel leaks" do
      attach_telemetry([[:capstan, :snapshot, :halt]])
      {:ok, store} = @in_memory.start_link()
      chunk1 = chunk(0, "#{@uuid}:1-5", [%{"id" => 1}], 1)

      RecordingSink.configure(
        report_to: self(),
        on_snapshot: fn _c, _m -> raise "SECRET_ROW_9f3a2b" end
      )

      coord =
        start_coordinator({@in_memory, store}, snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, chunk1, true}]}}
        )

      ref = Process.monitor(coord)
      send(coord, {:capstan_watermark, "#{@uuid}:1-6"})

      assert_receive {:capstan_halt, halt_reason}
      assert {:snapshot_processing_crashed, %Capstan.Error{reason: :unknown}} = halt_reason
      # The raise message (a stand-in for a leaked row value) is DISCARDED by Error.from/1.
      refute inspect(halt_reason) =~ "SECRET"

      assert_receive {:DOWN, ^ref, :process, ^coord,
                      {:shutdown, {:halt, {:snapshot_processing_crashed, _}}} = down}

      refute inspect(down) =~ "SECRET"

      assert_receive {:telemetry, [:capstan, :snapshot, :halt], %{},
                      %{reason: :snapshot_processing_crashed}}
    end

    test "a reader {:error, reason} halts fail-closed with that reason (loud)" do
      {:ok, store} = @in_memory.start_link()

      coord =
        start_coordinator({@in_memory, store}, snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:error, :snapshot_chunk_read_failed}]}}
        )

      # The halt fires during bootstrap (before we can monitor), so the LOUD `{:capstan_halt, _}`
      # is the reliable signal; the monitor then confirms the process is gone (reason is the
      # shutdown tuple if we beat the stop, else `:noproc`).
      ref = Process.monitor(coord)
      assert_receive {:capstan_halt, :snapshot_chunk_read_failed}
      assert_receive {:DOWN, ^ref, :process, ^coord, _reason}
    end
  end

  ## ===========================================================================
  ## Rule 1 (tripwire 12) — no PK/cursor in telemetry; op: :snapshot elides the record
  ## ===========================================================================

  describe "Rule 1 (tripwire 12)" do
    test "snapshot telemetry carries counts in MEASUREMENTS and only structural ids in METADATA" do
      attach_telemetry([
        [:capstan, :snapshot, :started],
        [:capstan, :snapshot, :chunk_completed],
        [:capstan, :snapshot, :completed]
      ])

      {:ok, store} = @in_memory.start_link()
      chunk1 = chunk(0, "#{@uuid}:1-5", [%{"id" => 1}, %{"id" => 2}], 2)

      coord =
        start_coordinator({@in_memory, store}, snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, chunk1, true}]}}
        )

      assert_receive {:telemetry, [:capstan, :snapshot, :started], started_meas, started_meta}
      assert started_meta == %{}
      assert started_meas.table_count == 1

      send(coord, {:capstan_watermark, "#{@uuid}:1-6"})

      assert_receive {:telemetry, [:capstan, :snapshot, :chunk_completed], meas, meta}
      # METADATA is structural identity ONLY — never a PK/cursor (the max_pk 2 must not appear).
      assert Enum.sort(Map.keys(meta)) == [:schema, :table]
      assert meta == %{schema: "s", table: "t"}
      refute Enum.any?(Map.values(meta), &(&1 == 2))
      # Counts live in (ungated) MEASUREMENTS.
      assert meas.row_count == 2
      assert meas.chunk_seq == 0

      assert_receive {:telemetry, [:capstan, :snapshot, :completed], _meas, comp_meta}
      assert comp_meta == %{}
    end

    test "an op: :snapshot Change elides the record value under inspect/1" do
      change = %Change{
        op: :snapshot,
        schema: "s",
        table: "t",
        record: %{"card_number" => "SENTINEL_4242"},
        old_record: nil
      }

      rendered = inspect(change)
      assert rendered =~ ":snapshot"
      refute rendered =~ "SENTINEL_4242"
      refute rendered =~ "card_number"
    end
  end

  ## ===========================================================================
  ## the assembler→coordinator sink call is :infinity (review F1)
  ## ===========================================================================

  describe "sink dispatch survives a coordinator busy in a slow chunk read (F1)" do
    test "a handle_transaction call stays queued past the default 5s timeout, then is served (:infinity)" do
      # The AssemblerServer dispatches handle_transaction/1 SYNCHRONOUSLY while the coordinator may
      # be busy for seconds inside a chunk read (a contended LOCK TABLES, retried per the budget).
      # The call MUST be :infinity — the DEFAULT 5000 ms GenServer.call timeout would fire mid-read
      # and tear a healthy backfill down. This test is deliberately slow: it holds the coordinator
      # in read_chunk PAST 5000 ms to prove the queued sink call is NOT timed out.
      # RED (revert :infinity -> the 5000 ms default): the queued call exits :timeout at 5000 ms, so
      # the `refute Task.yield(task, 5_300)` below sees `{:exit, {:timeout, _}}` (truthy) and fails.
      coord =
        start_coordinator(store_backed(), snap_state(%{table() => int_table(10)}),
          readers: %{table() => %{notify: self()}},
          table_order: [table()],
          chunk_reader: Capstan.Snapshot.CoordinatorTest.BlockingReader
        )

      # The coordinator is now blocked inside read_chunk (handle_continue :bootstrap).
      assert_receive {:reader_entered, ^coord}, 1_000

      t = txn([insert(5)])
      task = Task.async(fn -> Coordinator.handle_transaction(t) end)

      # Still queued behind the blocked read at 5_300 ms — PAST the default 5000 ms timeout. With
      # :infinity it is neither served (read still blocked) nor timed out (Task.yield -> nil). With
      # the default timeout it would have exited at 5000 ms (Task.yield -> {:exit, _}).
      refute Task.yield(task, 5_300)

      # Release the read (the receive runs IN the coordinator process); drive completes, then the
      # queued handle_transaction is processed.
      send(coord, :proceed)

      assert {:ok, position} = Task.await(task, 2_000)
      assert position == t.position
      assert_receive {:handle_transaction, forwarded}
      assert forwarded.changes == [insert(5)]
    end
  end

  ## ===========================================================================
  ## a SnapshotStore write fault is BUDGETED then halts (design § Preconditions)
  ## ===========================================================================

  describe "SnapshotStore write fault — budgeted retry then fail-closed halt" do
    test "a PERSISTENT store-write fault retries the shared budget then halts :snapshot_state_write_failed" do
      # design § Preconditions: a SnapshotStore fault is BUDGETED, then halts. A chunk emit persists
      # twice (delivered_pk before the emit, pk_cursor after); the FIRST persist here fails, so a
      # persistent write fault must retry the shared CheckpointStore counter (max_retries + 1
      # attempts) and halt fail-closed BEFORE any emit, NOT halt on the first fault.
      {:ok, fstore} = CountingFaultyStore.start_link(fail_until: :always)
      g = "#{@uuid}:1-6"
      c = chunk(0, g, [%{"id" => 42}], 42)

      coord =
        start_coordinator(
          {CountingFaultyStore, fstore},
          snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, c, true}]}},
          max_retries: 2
        )

      # A watermark covering G emits the chunk (handle_snapshot :ok), then persist fails.
      send(coord, {:capstan_watermark, g})

      assert_receive {:capstan_halt, :snapshot_state_write_failed}
      # BUDGET proof: max_retries(2) + 1 = 3 write attempts. RED (no budget / immediate halt): 1.
      assert CountingFaultyStore.count(fstore) == 3
    end

    test "a PERMANENT store reason (:config_invalid) halts IMMEDIATELY without spending the budget" do
      # permanent_reason?/1 short-circuits the budget: a mis-shaped store never un-breaks on
      # retry, so it halts on the first fault. RED (no permanent_reason?/1 check): it retries
      # max_retries times first (count == 6), wasting the budget on an unrecoverable fault.
      {:ok, fstore} =
        CountingFaultyStore.start_link(fail_until: :always, error_reason: :config_invalid)

      g = "#{@uuid}:1-6"
      c = chunk(0, g, [%{"id" => 42}], 42)

      coord =
        start_coordinator(
          {CountingFaultyStore, fstore},
          snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, c, true}]}},
          max_retries: 5
        )

      send(coord, {:capstan_watermark, g})

      assert_receive {:capstan_halt, :snapshot_state_write_failed}
      assert CountingFaultyStore.count(fstore) == 1
    end

    test "a TRANSIENT store-write fault (within budget, then succeeds) is survived — no halt" do
      # Fail the first persist attempt, then succeed: the budget rides through the blip and the
      # coordinator stays alive rather than tearing the pipeline down on a momentary store hiccup.
      {:ok, fstore} = CountingFaultyStore.start_link(fail_until: 1)
      g = "#{@uuid}:1-6"
      c = chunk(0, g, [%{"id" => 42}], 42)

      coord =
        start_coordinator(
          {CountingFaultyStore, fstore},
          snap_state(%{table() => int_table(:start)}),
          readers: %{table() => %{script: [{:chunk, c, true}, :done]}},
          max_retries: 3
        )

      send(coord, {:capstan_watermark, g})

      assert_receive {:handle_snapshot, _changes, _meta}
      refute_receive {:capstan_halt, _}, 200
      assert Process.alive?(coord)
    end
  end

  ## ===========================================================================
  ## terminate/2 — releases the shared query connection (F1: no source-conn leak)
  ## ===========================================================================

  describe "terminate/2 — closes the readers' shared Capstan.Query on stop" do
    test "the query socket is closed when the coordinator stops (else the source conn leaks)" do
      # The bootstrap opens ONE query connection all readers share; the coordinator owns it for
      # the backfill's life, so it MUST release it on stop (a halt or Supervisor.stop) — else the
      # authenticated source connection leaks. Uses a real loopback socket (hermetic, no MySQL).
      {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false])
      {:ok, port} = :inet.port(listen)
      {:ok, sock} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])

      query = %Capstan.Query{socket: {:gen_tcp, sock}}
      reader = %Capstan.Snapshot.ChunkReader{query: query}
      state = %Coordinator{readers: %{table() => reader}}

      # Sanity: the socket is open before terminate.
      assert :ok = :gen_tcp.send(sock, "x")

      assert :ok = Coordinator.terminate(:shutdown, state)

      # RED: without close_query in terminate/2, the send below still succeeds (socket alive).
      assert {:error, :closed} = :gen_tcp.send(sock, "x")

      :gen_tcp.close(listen)
    end

    test "an empty readers map (no snapshot tables) terminates cleanly" do
      assert :ok = Coordinator.terminate(:shutdown, %Coordinator{readers: %{}})
    end
  end

  ## ---------------------------------------------------------------------------
  ## helpers
  ## ---------------------------------------------------------------------------

  defp table, do: {"s", "t"}

  defp s_insert(code),
    do: %Change{op: :insert, schema: "s", table: "t", record: %{"code" => code}, old_record: nil}

  defp s_delete(code) do
    %Change{op: :delete, schema: "s", table: "t", record: nil, old_record: %{"code" => code}}
  end

  defp s_update(old, new) do
    %Change{
      op: :update,
      schema: "s",
      table: "t",
      record: %{"code" => new},
      old_record: %{"code" => old}
    }
  end

  defp string_table(cursor, done? \\ false, delivered \\ nil) do
    %{
      fingerprint: "fp",
      pk_columns: ["code"],
      pk_types: [:varchar],
      pk_cursor: cursor,
      delivered_pk: delivered || cursor,
      done?: done?
    }
  end

  # A string-PK reader stub carrying the introspected charset/collation + a never-covered
  # buffered chunk (mirrors gate_coordinator — the table stays ACTIVE with a fixed cursor).
  defp string_reader do
    buffered = chunk(0, "#{@uuid}:9000-9001", [%{"code" => "zzz"}], %{raw: "zzz", weight: <<>>})

    %{
      script: [{:chunk, buffered, false}],
      pk_columns: ["code"],
      pk_types: [:varchar],
      pk_charsets: [@charset],
      pk_collations: [@collation],
      query: :stub_query
    }
  end

  defp string_gate_coordinator(cursor) do
    start_coordinator(store_backed(), snap_state(%{table() => string_table(cursor)}),
      readers: %{table() => string_reader()},
      weight_resolver: StubWeightResolver
    )
  end

  # `delivered` defaults to `cursor` (steady state: the delivered high-water == the re-read floor);
  # a crash-window test passes `delivered` AHEAD of `cursor` to exercise the F1 delete backstop.
  defp int_table(cursor, done? \\ false, delivered \\ nil) do
    %{
      fingerprint: "fp",
      pk_columns: ["id"],
      pk_types: [:int],
      pk_cursor: cursor,
      delivered_pk: delivered || cursor,
      done?: done?
    }
  end

  defp snap_state(tables), do: %State{status: :snapshotting, p0: @p0, tables: tables}

  defp store_backed do
    {:ok, store} = @in_memory.start_link()
    {@in_memory, store}
  end

  defp chunk(seq, g, rows, max_pk),
    do: %Chunk{table: table(), seq: seq, g: g, rows: rows, max_pk: max_pk}

  defp pos, do: %Position{gtid_set: "#{@uuid}:1-101", file: nil, pos: nil}

  defp txn(changes) do
    %Transaction{
      gtid: "#{@uuid}:101",
      position: pos(),
      changes: changes,
      commit_ts: ~U[2026-07-21 00:00:00Z]
    }
  end

  defp insert(id),
    do: %Change{op: :insert, schema: "s", table: "t", record: %{"id" => id}, old_record: nil}

  defp delete(id),
    do: %Change{op: :delete, schema: "s", table: "t", record: nil, old_record: %{"id" => id}}

  defp pk_update(old_id, new_id) do
    %Change{
      op: :update,
      schema: "s",
      table: "t",
      record: %{"id" => new_id},
      old_record: %{"id" => old_id}
    }
  end

  defp foreign_insert(id),
    do: %Change{op: :insert, schema: "other", table: "x", record: %{"id" => id}, old_record: nil}

  # A coordinator whose one snapshot table stays ACTIVE (a single never-covered chunk buffers
  # forever), so `handle_transaction/1` gating can be exercised against a fixed cursor without
  # driving any real backfill.
  defp gate_coordinator(cursor) do
    buffered = chunk(0, "#{@uuid}:9000-9001", [%{"id" => 999}], 999)

    start_coordinator(store_backed(), snap_state(%{table() => int_table(cursor)}),
      readers: %{table() => %{script: [{:chunk, buffered, false}]}}
    )
  end

  # The coordinator is started UNLINKED (`GenServer.start`, not `start_link`): a fail-closed
  # halt exits `{:shutdown, {:halt, _}}`, which — through a link — would propagate to and kill
  # the (non-trapping) test process. Unlinked + `on_exit` cleanup keeps every halt/crash test
  # isolated. The registered name is `Coordinator` (fixed, per § Pinned decisions #4), so the
  # tests are `async: false` and each start reuses the freed name.
  defp start_coordinator(snapshot_store, snapshot_state, opts) do
    coord_opts =
      [
        sink: RecordingSink,
        assembler: self(),
        snapshot_store: snapshot_store,
        snapshot_state: snapshot_state,
        chunk_reader: Keyword.get(opts, :chunk_reader, StubReader),
        weight_resolver: Keyword.get(opts, :weight_resolver, Capstan.Snapshot.PrimaryKey),
        processed_set: Keyword.get(opts, :processed_set, ""),
        readers: Keyword.fetch!(opts, :readers)
      ] ++ table_order_opt(opts) ++ Keyword.take(opts, [:max_retries])

    {:ok, pid} = GenServer.start(Coordinator, coord_opts, name: Coordinator)
    # Best-effort teardown: a halt/crash test leaves the coordinator already dead, so catch the
    # `:noproc`/shutdown exit rather than race `Process.alive?/1` against `GenServer.stop/2`.
    on_exit(fn ->
      try do
        GenServer.stop(pid, :normal, 200)
      catch
        :exit, _ -> :ok
      end
    end)

    pid
  end

  defp table_order_opt(opts) do
    case Keyword.fetch(opts, :table_order) do
      {:ok, order} -> [table_order: order]
      :error -> []
    end
  end

  @doc false
  def forward_telemetry(name, measurements, metadata, %{test: test}) do
    send(test, {:telemetry, name, measurements, metadata})
  end

  defp attach_telemetry(events) do
    id = {:coordinator_test, System.unique_integer()}
    :telemetry.attach_many(id, events, &__MODULE__.forward_telemetry/4, %{test: self()})
    on_exit(fn -> :telemetry.detach(id) end)
    id
  end
end

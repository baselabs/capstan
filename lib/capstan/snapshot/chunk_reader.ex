defmodule Capstan.Snapshot.ChunkReader do
  # The brief-lock exact-`G` capture + PK-range paging + structural fingerprint (C2,
  # design Ch1 — THE linchpin).
  #
  # A `ChunkReader` owns a `Capstan.Query` connection and, per chunk of a snapshot table `T`,
  # captures the chunk rows paired with an **exact GTID position `G` that is a provable lower
  # bound on the chunk's read view for `T`**. That pairing is the correctness property the whole
  # snapshot rests on: a lock-free `@@gtid_executed` read LEADS InnoDB row-visibility under
  # concurrent commit (probe-confirmed: 300000/300000 under 3 writers), so a bare read would let
  # a stale chunk row overwrite a fresh streamed row — silent corruption. A brief `LOCK TABLES …
  # READ` quiesces `T`'s writes while `G` and a `START TRANSACTION WITH CONSISTENT SNAPSHOT` view
  # are captured together, making `G` exact.
  #
  # ## The pinned capture sequence (design § Pinned decisions #2)
  #
  # Per chunk of `T` from `cursor`, EXACTLY:
  #
  #     (i)   SET SESSION lock_wait_timeout = <bounded>   -- MDL default ~1yr; a bound turns a
  #                                                       --   contended lock into a HALT, not a wedge
  #     (ii)  LOCK TABLES `T` READ                        -- waits for in-flight T-writes, blocks new ones
  #     (iii) G = SELECT @@global.gtid_executed           -- EXACT: every T-txn <= G is committed AND visible
  #     (iv)  START TRANSACTION WITH CONSISTENT SNAPSHOT   -- pins the read view V; for T, V == state as-of G
  #     (v)   UNLOCK TABLES                                -- release; the pinned view V survives the unlock
  #     (vi)  SELECT <projected cols> FROM `T`             -- as-of V, lock-free
  #             WHERE pk > cursor ORDER BY pk LIMIT chunk_size + 1   -- +1 = finality look-ahead
  #     (vii) COMMIT
  #
  # Step (iii) uses `@@global.gtid_executed`; `gtid_executed` is a global-scoped variable, so
  # `@@global.gtid_executed` and the pinned decision's shorthand `@@gtid_executed` read the same
  # value. The projection is EXPLICIT (never `SELECT *`) so the chunk carries the full row image
  # and the per-chunk fingerprint is well-defined.
  #
  # ## Value-free halts
  #
  # Faults are classified POSITIONALLY, by which phase of the pinned sequence failed — this is
  # how the reader honours the forward-finding that `Capstan.Query.query/2` scrubs the
  # MySQL error CODE (so a lock-wait timeout `1205` and a chunk-read fault both return the same
  # value-free atom and cannot be told apart from the return value alone). The *statement that
  # failed* is the distinct signal instead:
  #
  #   * **`:snapshot_lock_unavailable`** — a fault while ACQUIRING the lock: the bounding
  #     `SET SESSION lock_wait_timeout` or the `LOCK TABLES … READ` itself. A lock-wait timeout
  #     (bounded by step (i)) and a missing `LOCK TABLES` privilege both surface here — both are
  #     "could not obtain the lock". Budgeted, then halts.
  #   * **`:snapshot_chunk_read_failed`** — a fault ONCE THE LOCK IS HELD or the view is being
  #     read: `SELECT @@global.gtid_executed`, `START TRANSACTION WITH CONSISTENT SNAPSHOT`,
  #     `UNLOCK TABLES`, the chunk `SELECT`, or `COMMIT`. The chunk `SELECT` is the canonical
  #     case; the surrounding view statements share its fate (the chunk could not be read
  #     consistently). Budgeted, then halts.
  #   * **`:snapshot_schema_drifted`** — the per-chunk structural fingerprint changed from the
  #     baseline (an in-flight DDL). PERMANENT (a drifted schema does not un-drift on retry), so
  #     it halts immediately without spending the budget. (The other drift arm — an observed
  #     `%Capstan.SchemaChange{}` on the table — is the coordinator's; the reader owns the
  #     fingerprint arm.)
  #   * **`{:unsupported_column_type, detail}`** — the column's type or value cannot be decoded.
  #     The reader halts before emitting the chunk.
  #
  # Budgeted faults reuse `Capstan.CheckpointStore.retry_decision/2` — the shared counter, never
  # re-derived — so retry semantics cannot drift from C1. Permanence is classified POSITIONALLY,
  # not via `CheckpointStore.permanent_reason?/1`: that helper only recognizes a store-config
  # fault (`:config_invalid`) and would misclassify a code-scrubbed reader fault, so schema drift
  # is marked permanent by construction (`check_fingerprint/1` returns `{:permanent, _}` directly)
  # and every lock/read fault is budgeted. The reader retries the whole capture on its OWN
  # connection; it does NOT reconnect (a reconnect re-verifies source
  # identity, Ch8, and is the coordinator's lifecycle concern) — a dead connection burns the budget
  # and halts fail-closed, which the coordinator then propagates.
  #
  # ## Rule 1 (design § Rule 1, tripwire 13)
  #
  # The `cursor` is a row VALUE embedded as a SQL literal in `WHERE pk > <cursor>`. On a
  # `:snapshot_chunk_read_failed` the failing SQL is NEVER logged or returned: `Capstan.Query`
  # never logs SQL and returns a value-free atom, and this module maps faults to bare atoms and
  # discards every raw fault term — so the cursor appears in no log, error, or crash report. The
  # produced `%Capstan.Snapshot.Chunk{}` derives a value-eliding `Inspect` (`rows`/`max_pk` are
  # never rendered). No row value or cursor is ever logged or telemetered here.
  @moduledoc false

  alias Capstan.Casting.Types
  alias Capstan.CheckpointStore
  alias Capstan.Query
  alias Capstan.Snapshot.Chunk
  alias Capstan.Snapshot.PrimaryKey

  @default_chunk_size 4096
  @default_lock_wait_timeout 5

  @gtid_sql "SELECT @@global.gtid_executed"
  @start_txn_sql "START TRANSACTION WITH CONSISTENT SNAPSHOT"
  @unlock_sql "UNLOCK TABLES"
  @commit_sql "COMMIT"
  @rollback_sql "ROLLBACK"

  @typedoc """
  The paging cursor: `:start`, or the previous chunk's `max_pk`.

  For a table with NO string PK column the cursor is the bare canonical PK (integer /
  binary / tuple). For a table WITH a string PK column it is the ADR-0012 DUAL form
  `%{raw: page_form, weight: gate_form}` — `raw` carries the column bytes that build the
  `WHERE pk > CONVERT(X'..' …) COLLATE …` literal (and is exactly what the binlog delivers
  for the same column), `weight` carries the server-computed collation weights the
  cursor-gate compares. At resume the `weight` half is RECOMPUTED from `raw`
  (`coordinator.ex`), so both halves always come from the same server.
  """
  @type cursor ::
          PrimaryKey.canonical_pk()
          | %{raw: PrimaryKey.canonical_pk(), weight: PrimaryKey.canonical_pk()}
          | :start

  @type t :: %__MODULE__{
          query: Query.t(),
          schema: String.t(),
          table: String.t(),
          pk_columns: [String.t()],
          pk_types: [PrimaryKey.pk_type()],
          pk_charsets: [nil | String.t()],
          pk_collations: [nil | String.t()],
          pk_indices: [non_neg_integer()],
          projection: [{String.t(), Types.text_type()}],
          fingerprint: String.t(),
          chunk_size: pos_integer(),
          lock_wait_timeout: pos_integer(),
          max_retries: non_neg_integer(),
          seq: non_neg_integer()
        }

  defstruct [
    :query,
    :schema,
    :table,
    :pk_columns,
    :pk_types,
    :pk_charsets,
    :pk_collations,
    :pk_indices,
    :projection,
    :fingerprint,
    :chunk_size,
    :lock_wait_timeout,
    :max_retries,
    :seq
  ]

  @type error :: atom() | Types.unsupported()

  @typedoc """
  The result of `read_chunk/2`:

    * `{:ok, chunk, final?, reader}` — a chunk of 1..chunk_size rows; `final?` is `true` when
      the one-row look-ahead (the chunk SELECT reads `LIMIT chunk_size + 1`) proved no further
      chunk exists — i.e. the read returned at most `chunk_size` rows. `final?` is derived from
      the look-ahead, NOT a `length < chunk_size` count, so a table whose row count is an exact
      multiple of `chunk_size` still gets a `final?: true` last chunk (the look-ahead proves
      the table is exhausted). `reader`
      carries the incremented sequence number.
    * `{:done, reader}` — the page from `cursor` is empty; the table is fully paged. Under the
      look-ahead a NON-empty table's last chunk is already `final?: true`, so this arises only
      for an empty table (a `:start` read that returns no rows).
    * `{:error, reason}` — a value-free halt, including a type or value refusal.
  """
  @type read_result ::
          {:ok, Chunk.t(), boolean(), t()}
          | {:done, t()}
          | {:error, error()}

  ## ---------------------------------------------------------------------------
  ## open/3 — introspect the PK, capture the baseline projection + fingerprint
  ## ---------------------------------------------------------------------------

  @doc """
  Opens a reader for `{schema, table}` over an established `Capstan.Query` handle.

  Introspects the order-faithful PK (via `Capstan.Snapshot.PrimaryKey.introspect/2`) and reads
  the table's ordinal column list to fix the EXPLICIT projection and the baseline structural
  fingerprint. Options:

    * `:chunk_size` — rows per chunk (default `#{@default_chunk_size}`).
    * `:lock_wait_timeout` — the bounded MDL wait, in seconds (default `#{@default_lock_wait_timeout}`).
    * `:max_retries` — the budgeted-fault retry ceiling (default
      `CheckpointStore.default_max_retries/0`).
    * `:seq` — the resume chunk sequence number (default `0`).
    * `:fingerprint` — a baseline fingerprint from durable state; when set, the first chunk's
      fingerprint is compared against IT (so a schema drift across a resume is caught on chunk 1)
      rather than against the freshly-read columns.

  Returns `{:ok, t()}` or a value-free `{:error, reason}` — an introspection halt
  (`:snapshot_table_no_primary_key`, `:snapshot_pk_unsupported_type`) surfaces unchanged; a
  transient fault reading `information_schema` (the PK introspection or the column list) surfaces
  `:snapshot_chunk_read_failed`. An unsupported column type halts at open.
  """
  @spec open(Query.t(), {String.t(), String.t()}, keyword()) :: {:ok, t()} | {:error, error()}
  def open(%Query{} = query, {schema, table}, opts \\ [])
      when is_binary(schema) and is_binary(table) do
    with {:ok, key} <- introspect_key(query, {schema, table}),
         {:ok, column_rows} <- read_columns_for_open(query, schema, table),
         {:ok, projection} <- projection_of(column_rows),
         :ok <- check_order_contract(query, key) do
      {:ok,
       %__MODULE__{
         query: query,
         schema: schema,
         table: table,
         pk_columns: key.pk_columns,
         pk_types: key.pk_types,
         pk_charsets: Map.get(key, :pk_charsets),
         pk_collations: Map.get(key, :pk_collations),
         pk_indices: pk_indices(key.pk_columns, projection),
         projection: projection,
         fingerprint: Keyword.get(opts, :fingerprint) || fingerprint_of(column_rows),
         chunk_size: Keyword.get(opts, :chunk_size, @default_chunk_size),
         lock_wait_timeout: Keyword.get(opts, :lock_wait_timeout, @default_lock_wait_timeout),
         max_retries: Keyword.get(opts, :max_retries, CheckpointStore.default_max_retries()),
         seq: Keyword.get(opts, :seq, 0)
       }}
    end
  end

  # The ADR-0012 order-contract canary, run ONCE per string pk column at open (bootstrap
  # and resume): MySQL's documented contract says WEIGHT_STRING byte order == ORDER BY
  # order, and the gate's every decision rests on that equality. A server whose two
  # orders disagree (a future release changing the CONTRACT, not just the byte form —
  # byte-form changes are absorbed by same-run comparison + the resume recompute) would
  # mis-gate silently; the canary refuses BEFORE any chunk or gate decision, fail-closed
  # and value-free. A canary QUERY fault is a transient open read fault (the same class
  # as the introspection reads).
  defp check_order_contract(query, %{
         pk_types: types,
         pk_charsets: charsets,
         pk_collations: collations
       }) do
    string_pins =
      types
      |> Enum.zip(charsets)
      |> Enum.zip(collations)
      |> Enum.filter(fn {{type, _cs}, _co} -> type in [:char, :varchar] end)
      |> Enum.map(fn {{_type, cs}, co} -> {cs, co} end)

    Enum.reduce_while(string_pins, :ok, fn {charset, collation}, :ok ->
      canary_one(query, charset, collation)
    end)
  end

  defp canary_one(query, charset, collation) do
    case canary_sequences(query, charset, collation) do
      {:ok, by_collation, by_weight} ->
        if PrimaryKey.order_contract_ok?(by_collation, by_weight),
          do: {:cont, :ok},
          else: {:halt, {:error, :snapshot_collation_contract_violated}}

      {:error, _reason} ->
        {:halt, {:error, :snapshot_chunk_read_failed}}
    end
  end

  defp canary_sequences(query, charset, collation) do
    with {:ok, by_collation} <-
           Query.query(query, PrimaryKey.order_contract_sql(charset, collation, :collation)),
         {:ok, by_weight} <-
           Query.query(query, PrimaryKey.order_contract_sql(charset, collation, :weight)) do
      {:ok, by_collation, by_weight}
    end
  end

  # A PK-classification halt (permanent, named) passes through unchanged; a transient
  # introspection read fault (a scrubbed `Query` reason) becomes the named `:snapshot_chunk_read_failed`.
  defp introspect_key(query, table) do
    case PrimaryKey.introspect(query, table) do
      {:ok, key} ->
        {:ok, key}

      {:error, reason}
      when reason in [:snapshot_table_no_primary_key, :snapshot_pk_unsupported_type] ->
        {:error, reason}

      {:error, _transient} ->
        {:error, :snapshot_chunk_read_failed}
    end
  end

  defp read_columns_for_open(query, schema, table) do
    case read_columns(query, schema, table) do
      {:ok, column_rows} -> {:ok, column_rows}
      {:error, _reason} -> {:error, :snapshot_chunk_read_failed}
    end
  end

  ## ---------------------------------------------------------------------------
  ## read_chunk/2 — the brief-lock exact-G capture for one chunk from `cursor`
  ## ---------------------------------------------------------------------------

  @doc """
  Reads the next chunk of rows with `pk > cursor` (or from the start when `cursor` is `:start`),
  paired with the chunk's exact GTID position `G`, under the pinned brief-lock capture sequence.

  Returns a `t:read_result/0`. The produced `%Capstan.Snapshot.Chunk{}`
  carries `g` (the exact lower bound), `rows` (the full row images as `column => value` maps),
  and `max_pk` (the canonical PK of the last row — the value the cursor advances to). Values
  use the same Elixir terms as streamed records. Faults are
  classified positionally to `:snapshot_lock_unavailable` / `:snapshot_chunk_read_failed`; a
  fingerprint change halts `:snapshot_schema_drifted`.
  """
  @spec read_chunk(t(), cursor()) :: read_result()
  def read_chunk(%__MODULE__{} = reader, cursor) do
    case attempt_with_budget(reader, cursor, 0) do
      # A zero-row table (empty on its FIRST page, cursor still `:start`) returns
      # the EMPTY FINAL chunk instead of a silent `{:done}` (C2c): the sink's
      # per-table completion signal is "a `final_chunk?: true` beat", and a table
      # with no rows must deliver exactly one — an empty one — or a sink gating
      # per-table readiness on it waits forever. A mid-table drained cursor (the
      # empty look-ahead AFTER non-empty pages) still takes `{:done}`: that table
      # already received its final chunk.
      {:ok, %Chunk{rows: []}, _final?} when cursor != :start ->
        {:done, reader}

      {:ok, %Chunk{} = chunk, final?} ->
        {:ok, chunk, final?, %{reader | seq: reader.seq + 1}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  ## ---------------------------------------------------------------------------
  ## budgeted retry over one capture attempt
  ## ---------------------------------------------------------------------------

  # A permanent outcome (schema drift) breaks out immediately; a budgeted phase fault retries
  # the WHOLE capture (a partial capture is cleaned up first) until the shared counter halts.
  defp attempt_with_budget(reader, cursor, attempt) do
    case attempt(reader, cursor) do
      {:ok, chunk, final?} ->
        {:ok, chunk, final?}

      {:permanent, reason} ->
        {:error, reason}

      {:fault, phase} ->
        cleanup(reader)

        case CheckpointStore.retry_decision(attempt, reader.max_retries) do
          :retry -> attempt_with_budget(reader, cursor, attempt + 1)
          :halt -> {:error, halt_reason(phase)}
        end
    end
  end

  # One capture attempt: the per-chunk fingerprint check (permanent drift halt), then the pinned
  # brief-lock sequence, then the finality look-ahead split. Returns `{:ok, chunk, final?}` |
  # `{:permanent, reason}` | `{:fault, phase}`.
  defp attempt(reader, cursor) do
    with :ok <- check_fingerprint(reader),
         {:ok, g, rows} <- run_capture(reader, cursor) do
      {kept, final?} = split_lookahead(rows, reader.chunk_size)

      case build_chunk(reader, g, kept) do
        {:ok, chunk} -> {:ok, chunk, final?}
        {:error, reason} -> {:permanent, reason}
      end
    end
  end

  # The chunk SELECT reads one extra look-ahead row (`LIMIT chunk_size + 1`, `chunk_sql/2`). MORE
  # than `chunk_size` rows back ⇒ a further chunk exists: drop the look-ahead row, `final?: false`.
  # At most `chunk_size` back ⇒ this is the table's LAST chunk, `final?: true`. Deriving finality
  # from a `length < chunk_size` count is WRONG for a table whose row count is an exact multiple of
  # `chunk_size` — its last full page would never be `final?` and the sink would never learn the
  # table completed. The dropped look-ahead row (`pk >` the kept chunk's `max_pk`) is
  # re-read as the first row of the NEXT chunk — identical to any chunk boundary, no row skipped or
  # duplicated within the snapshot, and `build_chunk/3` computes `max_pk` from the KEPT rows.
  defp split_lookahead(rows, chunk_size) do
    if length(rows) > chunk_size,
      do: {Enum.take(rows, chunk_size), false},
      else: {rows, true}
  end

  # Re-read the ordinal column list and compare its fingerprint to the baseline (per-chunk drift
  # guard, tripwire 8). A read fault here is a read-phase fault (budgeted); a CHANGED fingerprint
  # is a permanent drift halt.
  defp check_fingerprint(reader) do
    case read_columns(reader.query, reader.schema, reader.table) do
      {:ok, column_rows} ->
        if fingerprint_of(column_rows) == reader.fingerprint,
          do: :ok,
          else: {:permanent, :snapshot_schema_drifted}

      {:error, _reason} ->
        {:fault, :read}
    end
  end

  # The pinned capture sequence (design § Pinned decisions #2), byte-exact in order. The `with`
  # tags each step with its phase so the `else` maps the fault positionally: the lock-acquisition
  # steps ((i) SET, (ii) LOCK) → `:lock`; the view/read steps ((iii)-(vii)) → `:read`.
  defp run_capture(reader, cursor) do
    q = reader.query

    with {:lock, {:ok, _}} <- {:lock, Query.query(q, set_timeout_sql(reader))},
         {:lock, {:ok, _}} <- {:lock, Query.query(q, lock_sql(reader))},
         {:read, {:ok, [[g]]}} when is_binary(g) <- {:read, Query.query(q, @gtid_sql)},
         {:read, {:ok, _}} <- {:read, Query.query(q, @start_txn_sql)},
         {:read, {:ok, _}} <- {:read, Query.query(q, @unlock_sql)},
         {:read, {:ok, rows}} <- {:read, Query.query(q, chunk_sql(reader, cursor))},
         {:read, {:ok, _}} <- {:read, Query.query(q, @commit_sql)} do
      {:ok, g, rows}
    else
      {:lock, _fault} -> {:fault, :lock}
      {:read, _fault} -> {:fault, :read}
    end
  end

  # Best-effort teardown after a failed attempt: end any open snapshot txn, then release any held
  # table lock. Both are value-free and ignore their result (the socket may already be gone). A
  # subsequent retry re-issues LOCK TABLES, which itself implicitly releases prior locks.
  defp cleanup(reader) do
    _ = Query.query(reader.query, @rollback_sql)
    _ = Query.query(reader.query, @unlock_sql)
    :ok
  end

  defp halt_reason(:lock), do: :snapshot_lock_unavailable
  defp halt_reason(:read), do: :snapshot_chunk_read_failed

  ## ---------------------------------------------------------------------------
  ## chunk construction
  ## ---------------------------------------------------------------------------

  defp build_chunk(reader, g, rows) do
    rows
    |> Enum.reduce_while({:ok, []}, fn row, {:ok, records} ->
      case row_record(reader.projection, row, %{}) do
        {:ok, record} -> {:cont, {:ok, [record | records]}}
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, records} ->
        {:ok,
         %Chunk{
           table: {reader.schema, reader.table},
           seq: reader.seq,
           g: g,
           rows: Enum.reverse(records),
           max_pk: max_pk(reader, rows)
         }}

      {:error, _} = error ->
        error
    end
  end

  # A full row image as a `column_name => value` map — over EXACTLY the table's projection.
  # The appended WEIGHT_STRING cursor columns ride the chunk SELECT but are dropped here:
  # a delivered record's keys are the table's columns, exactly as a streamed change's would
  # be (ADR-0012 finding 6 — weight bytes are cursor-internal and never delivered).
  defp row_record([], _weight_cells, record), do: {:ok, record}

  defp row_record([{column, type} | projection], [value | rest], record) do
    with {:ok, term} <- Types.cast_text(type, value) do
      row_record(projection, rest, Map.put(record, column, term))
    end
  end

  defp row_record([_ | _], [], _record), do: {:error, :snapshot_chunk_read_failed}

  defp max_pk(_reader, []), do: nil

  # The cursor the next page resumes from. A table with NO string PK column keeps the bare
  # canonical PK (pre-ADR-0012 shape). A string-PK table gets the DUAL cursor: `raw` is the
  # page form (the pk columns' wire values — the string columns' CAST-AS-BINARY column bytes)
  # and `weight` the gate form (canonical, with each string column's appended
  # WEIGHT_STRING value in place of its raw).
  defp max_pk(reader, rows) do
    last = List.last(rows)
    raws = Enum.map(reader.pk_indices, &Enum.at(last, &1))

    if string_pk?(reader) do
      # The appended weight cells sit AFTER the projection, POSITIONALLY paired with the
      # string pk columns in ordinal order (never matched by value — two string columns
      # can carry the same raw bytes).
      weight_cells = Enum.drop(last, length(reader.projection))
      string_ordinals = string_pk_ordinals(reader)
      weight_by_ordinal = Map.new(Enum.zip(string_ordinals, weight_cells))

      paired =
        reader.pk_types
        |> Enum.with_index()
        |> Enum.map(fn
          {type, i} when type in [:char, :varchar] ->
            weight = Map.fetch!(weight_by_ordinal, i)
            {Enum.at(raws, i), weight}

          {_type, i} ->
            Enum.at(raws, i)
        end)

      %{raw: page_form(reader, raws), weight: PrimaryKey.canonical(reader.pk_types, paired)}
    else
      PrimaryKey.canonical(reader.pk_types, raws)
    end
  end

  # The pk positions (0-based, in ordinal order) whose columns are string-typed.
  defp string_pk_ordinals(reader) do
    reader.pk_types
    |> Enum.with_index()
    |> Enum.filter(fn {type, _i} -> type in [:char, :varchar] end)
    |> Enum.map(fn {_type, i} -> i end)
  end

  # The page form over the pk columns' wire values: string columns contribute their raw
  # column bytes, integer columns their canonical value (identical to the pre-0012 cursor
  # for integer tables, where raw == canonical).
  defp page_form(reader, raws) do
    values =
      reader.pk_types
      |> Enum.zip(raws)
      |> Enum.map(fn
        {type, raw} when type in [:char, :varchar] -> raw
        {type, raw} -> PrimaryKey.canonical([type], [raw])
      end)

    case values do
      [single] -> single
      many -> List.to_tuple(many)
    end
  end

  defp string_pk?(reader), do: Enum.any?(reader.pk_types, &(&1 in [:char, :varchar]))

  # The string PK columns in ordinal order (their WEIGHT_STRING columns append in this order).
  defp string_pk_columns(reader) do
    string_pk_ordinals(reader) |> Enum.map(&Enum.at(reader.pk_columns, &1))
  end

  ## ---------------------------------------------------------------------------
  ## SQL builders (identifiers backtick-quoted; the cursor is a value literal — Rule 1)
  ## ---------------------------------------------------------------------------

  # Match the binlog's UTC timestamp, original column encoding and unpadded
  # CHAR. The query session is private to the snapshot.
  defp set_timeout_sql(reader) do
    "SET SESSION lock_wait_timeout = #{reader.lock_wait_timeout}, " <>
      "SESSION time_zone = '+00:00', SESSION character_set_results = NULL, " <>
      "SESSION sql_mode = TRIM(BOTH ',' FROM REPLACE(CONCAT(',', @@SESSION.sql_mode, ','), " <>
      "',PAD_CHAR_TO_FULL_LENGTH,', ','))"
  end

  defp lock_sql(reader), do: "LOCK TABLES #{qualified(reader)} READ"

  # `LIMIT chunk_size + 1`: the +1 is the finality look-ahead (`split_lookahead/2`) — reading one
  # row past the chunk lets the reader tell "this is the last chunk" from "a further chunk exists"
  # without a trailing empty page, so an exact-multiple table's last chunk is still `final?: true`.
  # A string-PK table's select list carries the pk column's RAW COLUMN BYTES (`CAST(col AS
  # BINARY)` — identical to the binlog-delivered form; utf8mb4 is byte-identical to the previous
  # text-protocol projection) plus one appended `WEIGHT_STRING(pk)` column per string pk column
  # (ADR-0012) — the cursor's weight half, never a delivered-row key.
  defp chunk_sql(reader, cursor) do
    "SELECT #{select_list(reader)} FROM #{qualified(reader)}" <>
      where_clause(reader, cursor) <>
      " ORDER BY #{order_list(reader.pk_columns)}" <>
      " LIMIT #{reader.chunk_size + 1}"
  end

  # `:start` reads from the beginning (no lower bound); else a keyset predicate `pk > cursor`.
  # For a composite PK the row-value form `(c1, c2) > (v1, v2)` matches MySQL row-value ORDER BY
  # (and hence `PrimaryKey.compare/2`'s tuple order). A string-PK table's cursor is the ADR-0012
  # dual form — the literal is built from its `raw` half.
  defp where_clause(_reader, :start), do: ""

  defp where_clause(reader, cursor) do
    values = cursor_values(reader, cursor)
    cols = reader.pk_columns

    literal =
      reader.pk_types
      |> Enum.zip(values)
      |> Enum.with_index()
      |> Enum.map_join(", ", fn {{type, value}, i} ->
        scalar_literal(type, value, pin(reader, i))
      end)

    if length(cols) == 1,
      do: " WHERE #{ident(hd(cols))} > #{literal}",
      else: " WHERE (#{Enum.map_join(cols, ", ", &ident/1)}) > (#{literal})"
  end

  # The cursor's PAGE-form values as a list: the dual cursor contributes `.raw`; a bare cursor
  # (a non-string table — where raw == canonical) list-ifies directly.
  defp cursor_values(_reader, %{raw: raw}), do: form_values(raw)
  defp cursor_values(_reader, cursor), do: form_values(cursor)

  defp form_values(value) when is_tuple(value), do: Tuple.to_list(value)
  defp form_values(value), do: [value]

  # Integer PKs → a decimal literal; BINARY/VARBINARY → a hex string literal `X'..'` (byte-wise,
  # matching MySQL binary comparison). A string PK → the COLLATE-pinned CONVERT form over the
  # raw column bytes: the pin is LOAD-BEARING (an unpinned CONVERT carries the charset-DEFAULT
  # collation — a different order space — and raises ERROR 1267 on non-default collations).
  defp scalar_literal(type, value, _pin)
       when type in [:binary, :varbinary] and is_binary(value),
       do: "X'" <> Base.encode16(value) <> "'"

  defp scalar_literal(_type, value, _pin) when is_integer(value), do: Integer.to_string(value)

  defp scalar_literal(type, raw, {charset, collation})
       when type in [:char, :varchar] and is_binary(raw) do
    "CONVERT(X'#{Base.encode16(raw)}' USING #{charset}) COLLATE #{collation}"
  end

  # The per-column (charset, collation) pin for a string pk column; nil for others.
  defp pin(%{pk_charsets: charsets, pk_collations: collations}, i) do
    case {Enum.at(charsets || [], i), Enum.at(collations || [], i)} do
      {charset, collation} when is_binary(charset) and is_binary(collation) ->
        {charset, collation}

      _ ->
        nil
    end
  end

  # Project each typed column and append the WEIGHT_STRING columns in string PK order.
  defp select_list(reader) do
    string_keys = string_pk_columns(reader)

    columns =
      Enum.map(reader.projection, fn
        {col, type} when type in [:float, :double] ->
          # A plain FLOAT or a fixed-scale FLOAT/DOUBLE may format with reduced
          # precision. Multiplication by an approximate numeric 1 promotes the
          # result to an unrestricted DOUBLE without changing the stored IEEE value.
          "#{ident(col)} * 1e0"

        {col, _type} ->
          if col in string_keys, do: "CAST(#{ident(col)} AS BINARY)", else: ident(col)
      end)

    weights = Enum.map(string_keys, &"WEIGHT_STRING(#{ident(&1)})")
    Enum.join(columns ++ weights, ", ")
  end

  defp order_list(columns), do: Enum.map_join(columns, ", ", &ident/1)

  defp qualified(reader), do: "#{ident(reader.schema)}.#{ident(reader.table)}"

  # A backtick-quoted identifier with embedded backticks doubled (the MySQL escape) — guards a
  # schema/table/column name that would otherwise break the statement.
  defp ident(name), do: "`" <> String.replace(name, "`", "``") <> "`"

  ## ---------------------------------------------------------------------------
  ## column introspection — the explicit projection + the structural fingerprint
  ## ---------------------------------------------------------------------------

  defp read_columns(query, schema, table) do
    Query.query(query, columns_sql(schema, table))
  end

  defp columns_sql(schema, table) do
    "SELECT COLUMN_NAME, COLUMN_TYPE, ORDINAL_POSITION " <>
      "FROM information_schema.COLUMNS " <>
      "WHERE TABLE_SCHEMA = #{literal(schema)} AND TABLE_NAME = #{literal(table)} " <>
      "ORDER BY ORDINAL_POSITION"
  end

  # The ordinal column names — the EXPLICIT projection (never `SELECT *`), so the chunk carries
  # the full row image in a stable order.
  defp projection_of(column_rows) do
    column_rows
    |> Enum.sort_by(fn [_name, _type, ordinal] -> String.to_integer(ordinal) end)
    |> Enum.reduce_while({:ok, []}, fn [name, type, _ordinal], {:ok, projection} ->
      case Types.text_type(type) do
        {:ok, type} -> {:cont, {:ok, [{name, type} | projection]}}
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, projection} -> {:ok, Enum.reverse(projection)}
      {:error, _} = error -> error
    end
  end

  # A stable structural fingerprint over the ordinal `(name, column_type)` pairs. Any add / drop
  # / rename / retype changes it, so a per-chunk re-read that differs from the baseline is a drift.
  defp fingerprint_of(column_rows) do
    material =
      column_rows
      |> Enum.sort_by(fn [_name, _type, ordinal] -> String.to_integer(ordinal) end)
      |> Enum.map_join("\n", fn [name, type, ordinal] -> "#{ordinal}|#{name}|#{type}" end)

    :sha256
    |> :crypto.hash(material)
    |> Base.encode16()
  end

  defp pk_indices(pk_columns, projection) do
    Enum.map(pk_columns, fn col -> Enum.find_index(projection, &match?({^col, _}, &1)) end)
  end

  # A single-quoted SQL string literal (schema/table are structural identity, not a row value);
  # backslash and single-quote escaped for the default sql_mode. Mirrors `PrimaryKey.literal/1`.
  defp literal(value) do
    escaped = value |> String.replace("\\", "\\\\") |> String.replace("'", "''")
    "'" <> escaped <> "'"
  end
end

defmodule Capstan do
  @moduledoc """
  Starts and stops capstan pipelines. A pipeline reads a MySQL source's row-based binary log
  as a replica and delivers each committed transaction to a `Capstan.Sink` module, recording
  its progress as a GTID set.

  Start one with `start_link/1`, or embed it in a supervision tree with
  `{Capstan, options}`. Each pipeline is configured entirely through its options; capstan
  keeps no global state.

      Capstan.start_link(
        connection: [
          host: "replica.internal",
          port: 3306,
          username: "capstan",
          password: System.fetch_env!("CAPSTAN_PASSWORD"),
          ssl_opts: [cacertfile: "/etc/myapp/mysql-ca.pem"]
        ],
        server_id: 4242,
        sink: MyApp.OrdersSink,
        checkpoint_store: [module: MyApp.CheckpointStore, options: [pipeline: "orders"]],
        tables: [{"shop", "orders"}]
      )

  The guides cover each part of the configuration: "Delivery and checkpoints" for
  checkpoint modes, batching and start positions, "Initial snapshot" for `snapshot:`,
  "Connect over TLS" for `ssl_opts`, and "Halts and errors" for every failure reason.
  """

  alias Capstan.Config
  alias Capstan.Pipeline
  alias Capstan.Position

  @doc """
  Validates `opts` and starts a pipeline under a new supervisor.

  Returns `{:ok, supervisor_pid}`, or `{:error, reason}` with a value-free reason when the
  options are invalid or a start-up step fails; the reasons are listed in the "Halts and
  errors" guide. A returned pid means the options were accepted. The streaming connection
  to the source is made afterwards, so a wrong host, password or server setting appears as
  a halt and a `[:capstan, :connection, :halt]` event, not as an error here.
  `start_position: :current` and the initial snapshot's bootstrap read from the source
  during the call and return their failures here.

  ## Options

    * `:connection` (required) - a keyword list:
      * `:host` (required) - host name or address, a string or charlist.
      * `:port` (required) - TCP port, `1..65535`.
      * `:username` (required) - the replication account.
      * `:password` - defaults to `""`.
      * `:database` - default schema for the session, or `nil` (the default).
      * `:ssl` - defaults to `true`.
      * `:ssl_opts` - `:ssl` client options. With `ssl: true` they must include
        `:cacertfile`, `:cacerts` or `:verify`.
      * `:auth_plugins` - accepted authentication plugins, defaults to
        `[:caching_sha2_password]`; add `:mysql_native_password` to allow it.
    * `:server_id` (required) - positive integer, unique among the source's replicas.
    * `:sink` (required) - a module implementing `Capstan.Sink`.
    * `:checkpoint_store` - `[module: module, options: keyword]`, a
      `Capstan.CheckpointStore` started with `module.start_link(options)`. Leave it out
      for sink-owned checkpoints, where the sink implements `c:Capstan.Sink.checkpoint/0`.
    * `:start_position` - `:checkpoint` (default), `:current` or a `Capstan.Position`.
    * `:tables` - `:all` (default) or a list of `{schema, table}` string tuples to capture.
    * `:snapshot` - `[tables: list | :all, store: [module: module, options: keyword],
      chunk_size: pos_integer]` to backfill existing rows; `chunk_size` defaults to `4096`.
    * `:batch` - `[max_transactions: pos_integer, flush_ms: pos_integer, mode: :lib_owned |
      :sink_owned]`; defaults `1000`, `500` and `:lib_owned`. Leave it out to checkpoint
      every transaction.
    * `:xa` - `:refuse` (default) or `:track`.
    * `:max_prepared_transactions` - positive integer, defaults to `10_000`.
    * `:max_command_retries` - non-negative integer, defaults to `5`.
    * `:reconnect_backoff` - milliseconds between reconnects, defaults to `1_000`.
    * `:heartbeat_period_ms` - defaults to `15_000`.
    * `:stream_timeout_ms` - defaults to `60_000`; must exceed `:heartbeat_period_ms`.
    * `:id` - the child spec id, defaults to `Capstan`.

  Timer values must be positive integers no greater than `4_294_967_295`. Any other key,
  at any level, is refused with `:unknown_option`.
  """
  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(opts) when is_list(opts) do
    with {:ok, config} <- Config.validate(opts),
         :ok <- Pipeline.validate_sink(opts),
         :ok <- validate_checkpoint_store(opts),
         :ok <- validate_start_position(opts),
         {:ok, snapshot} <- Config.validate_snapshot(opts),
         :ok <- Pipeline.validate_snapshot_tables(opts, snapshot) do
      Capstan.Supervisor.start_link(wiring(config, opts, snapshot))
    end
  end

  def start_link(_opts), do: {:error, :config_invalid}

  @doc """
  Returns a child spec, so a pipeline can run in your supervision tree as
  `{Capstan, options}`. The options are those of `start_link/1`; give each pipeline a
  distinct `:id` when one supervisor runs several.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: Keyword.get(opts, :id, __MODULE__),
      start: {__MODULE__, :start_link, [opts]},
      type: :supervisor
    }
  end

  @doc "Stop a running pipeline supervisor started by `start_link/1`."
  @spec stop(pid()) :: :ok
  def stop(supervisor) when is_pid(supervisor), do: Supervisor.stop(supervisor)

  # C1a: sink-owned checkpoint mode RUNS (ADR-0004's deferred arm, landed). The sink
  # persists its data and the position atomically; the AssemblerServer reads the resume
  # position from c:Sink.checkpoint/0 and advances in-memory after each durable
  # sink write. No store child is wired in this mode.

  # Fail closed on a malformed lib-owned checkpoint store BEFORE any child starts, so a
  # missing `:module` surfaces as a clean `{:error, :checkpoint_store_required}` from
  # `start_link/1` rather than a `KeyError` crash deep in `AssemblerServer` init. An
  # unrecognized block key (a typo) refuses `:unknown_option` — same posture as
  # `Config.validate/1`. Sink-owned mode has NO store (the sink is the checkpoint), so
  # the check is skipped there, but a PRESENT mis-shaped one still refuses. A snapshot
  # always needs the store: its bootstrap seeds the start position there before the
  # stream reads it, so a snapshot without one refuses `:checkpoint_store_required`.
  defp validate_checkpoint_store(opts) do
    if Pipeline.lib_mode?(opts) or Keyword.has_key?(opts, :checkpoint_store) or
         Keyword.has_key?(opts, :snapshot) do
      validate_checkpoint_store_shape(opts)
    else
      :ok
    end
  end

  defp validate_checkpoint_store_shape(opts) do
    case Keyword.get(opts, :checkpoint_store) do
      config when is_list(config) ->
        cond do
          not Keyword.keyword?(config) ->
            {:error, :checkpoint_store_required}

          Enum.any?(Keyword.keys(config), &(&1 not in [:module, :options])) ->
            {:error, :unknown_option}

          not (is_atom(Keyword.get(config, :module)) and Keyword.get(config, :module) != nil) ->
            {:error, :checkpoint_store_required}

          true ->
            :ok
        end

      _ ->
        {:error, :checkpoint_store_required}
    end
  end

  # C1b: `:start_position` accepts `:checkpoint` (default — resume from the position
  # authority: the checkpoint store in lib-owned mode, `c:Sink.checkpoint/0` in
  # sink-owned), an explicit `%Position{}` (resume BOTH the dump and the assembler
  # watermark from it — the operator asserts this is a safe resume point), or `:current`
  # (resume from the server's live `@@gtid_executed`, read pre-dump). Anything else is a
  # config error.
  defp validate_start_position(opts) do
    case Keyword.get(opts, :start_position, :checkpoint) do
      :checkpoint -> :ok
      %Position{} -> :ok
      :current -> :ok
      _other -> {:error, :config_invalid}
    end
  end

  # Threads the validated wiring to the supervisor. When `snapshot` is `nil` (pure C1) the
  # keyword is IDENTICAL to C1's — byte-for-byte unchanged; the `:snapshot` key is appended
  # only in snapshot mode, so the C1 supervisor sees exactly what it always saw.
  defp wiring(config, opts, snapshot) do
    base = [
      sink: Keyword.fetch!(opts, :sink),
      checkpoint_store: Keyword.get(opts, :checkpoint_store),
      connection: config.connection,
      server_id: config.server_id,
      max_command_retries: config.max_command_retries,
      xa: config.xa,
      max_prepared_transactions: config.max_prepared_transactions,
      batch: config.batch,
      reconnect_backoff: config.reconnect_backoff,
      heartbeat_period_ms: config.heartbeat_period_ms,
      stream_timeout_ms: config.stream_timeout_ms,
      start_position: Keyword.get(opts, :start_position, :checkpoint),
      tables: Keyword.get(opts, :tables, :all)
    ]

    case snapshot do
      nil -> base
      %{} = snapshot_config -> base ++ [snapshot: snapshot_config]
    end
  end
end

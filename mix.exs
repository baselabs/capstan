defmodule Capstan.MixProject do
  use Mix.Project

  @version "1.3.3"
  @source_url "https://github.com/baselabs/capstan"

  def project do
    [
      app: :capstan,
      version: @version,
      elixir: "~> 1.15",
      start_permanent: Mix.env() == :prod,
      elixirc_paths: elixirc_paths(Mix.env()),
      consolidate_protocols: Mix.env() != :test,
      # Coverage measures the SHIPPED library — the test-support harness (the manual fixture
      # capture tool, the substrate case scaffolding, the value-free sweep) is scaffolding,
      # not product. The threshold stays Mix's default 90 and is enforced by the CI cover step.
      test_coverage: [
        ignore_modules: [~r/^Capstan\.(FixtureCapture|MysqlCase|ValueFree)/]
      ],
      deps: deps(),
      package: package(),
      docs: docs(),
      aliases: aliases(),
      name: "Capstan",
      description:
        "MySQL change data capture for Elixir: streams committed row changes from the " <>
          "binary log to your sink and halts rather than skip data. At-least-once delivery, " <>
          "or effect-once with sink-owned checkpoints.",
      source_url: @source_url,
      homepage_url: @source_url,
      dialyzer: [
        plt_add_apps: [:mix, :ex_unit, :decimal, :jason],
        plt_core_path: "priv/plts",
        plt_local_path: "priv/plts"
      ]
    ]
  end

  def cli do
    [preferred_envs: [credo: :test, dialyzer: :test]]
  end

  def application do
    [extra_applications: [:logger, :crypto, :ssl]]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      # Runtime. The binlog protocol client is implemented in-library over :gen_tcp
      # (probe-proven 2026-07-20); there is no MySQL replication-protocol dependency
      # to inherit. MyXQL is NOT a dependency — it is the Apache-2.0 reference for
      # the connection handshake, read at authoring time, never linked.
      {:decimal, "~> 3.1"},
      {:jason, "~> 1.4"},
      {:telemetry, "~> 1.0"},
      # Dev/Test
      # dotenvy loads the dev MySQL substrate tunables from .env in config/runtime.exs (Base-family
      # pattern). Scoped :dev/:test — capstan is a published library and must not force it on
      # consumers; config/ is not shipped to Hex either (see `package.files`).
      {:dotenvy, "~> 1.1", only: [:dev, :test]},
      {:ex_doc, "~> 0.31", only: :dev, runtime: false},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:stream_data, "~> 1.0", only: [:dev, :test]},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false},
      {:mix_audit, "~> 2.1", only: [:dev, :test], runtime: false}
    ]
  end

  defp package do
    [
      maintainers: ["rjpalermo"],
      # The tarball ships the code and every page the generated documentation renders, so
      # relative links resolve on HexDocs and in the dependency source. Contributor material
      # (CONTRIBUTING.md, scripts/, examples/, test/) stays in the repository and is linked
      # absolutely. Keep this list, `docs/0` extras and .github/hex-packages.json in step.
      files:
        ~w(lib .formatter.exs mix.exs README.md LICENSE NOTICE CHANGELOG.md SECURITY.md usage-rules.md documentation docs/adr),
      licenses: ["MIT"],
      links: %{
        "GitHub" => @source_url,
        "Changelog" => "https://hexdocs.pm/capstan/changelog.html",
        "Documentation" => "https://hexdocs.pm/capstan"
      }
    ]
  end

  defp docs do
    [
      main: "readme",
      source_ref: "baselabs_capstan-v#{@version}",
      source_url: @source_url,
      extras: [
        {"README.md", title: "Home"},
        "documentation/tutorials/getting-started.livemd",
        "documentation/topics/source/compatibility.md",
        "documentation/topics/delivery/delivery-and-checkpoints.md",
        "documentation/topics/delivery/schema-changes.md",
        "documentation/topics/snapshots/initial-snapshot.md",
        "documentation/topics/operations/halts.md",
        "documentation/topics/operations/telemetry.md",
        "documentation/how-to/write-an-idempotent-sink.md",
        "documentation/how-to/start-from-now.md",
        "documentation/how-to/backfill-existing-rows.md",
        "documentation/how-to/batch-deliveries.md",
        "documentation/how-to/connect-over-tls.md",
        "documentation/how-to/stream-from-aurora-mysql.md",
        "documentation/how-to/stream-xa-transactions.md",
        "documentation/how-to/upgrade-to-2-0.md",
        {"usage-rules.md", title: "Usage rules"},
        "CHANGELOG.md",
        {"SECURITY.md", title: "Security policy"},
        "docs/adr/index.md",
        "docs/adr/0001-position-and-dedup-model.md",
        "docs/adr/0002-fail-closed-server-preconditions.md",
        "docs/adr/0003-transaction-shape-and-checkpoint-semantics.md",
        "docs/adr/0004-c1-scope-lib-owned-checkpoint-only.md",
        "docs/adr/0005-initial-snapshot-cursor-gate-brief-lock.md",
        "docs/adr/0006-xa-prepare-commit-tracking.md",
        "docs/adr/0007-value-free-boundary-rule-1.md",
        "docs/adr/0008-pure-elixir-protocol-client.md",
        "docs/adr/0009-fail-closed-supervision-and-streaming-liveness.md",
        "docs/adr/0010-exclusive-end-bound-of-com-binlog-dump-gtid.md",
        "docs/adr/0011-transaction-compression-precondition.md",
        "docs/adr/0012-collation-string-pk-weight-cursor.md",
        "docs/adr/0013-aurora-mysql-source.md"
      ],
      groups_for_extras: [
        Tutorials: ~r{documentation/tutorials/},
        "Topics: Source": ~r{documentation/topics/source/},
        "Topics: Delivery": ~r{documentation/topics/delivery/},
        "Topics: Snapshots": ~r{documentation/topics/snapshots/},
        "Topics: Operations": ~r{documentation/topics/operations/},
        "How-to": ~r{documentation/how-to/},
        Reference: ["usage-rules.md", "CHANGELOG.md", "SECURITY.md"],
        "Architecture decisions": ~r{docs/adr/}
      ],
      # The ADRs and the changelog are historical records: they name modules that are now
      # internal and hidden from the API reference.
      skip_undefined_reference_warnings_on: [
        "CHANGELOG.md",
        "docs/adr/index.md",
        "docs/adr/0001-position-and-dedup-model.md",
        "docs/adr/0002-fail-closed-server-preconditions.md",
        "docs/adr/0003-transaction-shape-and-checkpoint-semantics.md",
        "docs/adr/0004-c1-scope-lib-owned-checkpoint-only.md",
        "docs/adr/0005-initial-snapshot-cursor-gate-brief-lock.md",
        "docs/adr/0006-xa-prepare-commit-tracking.md",
        "docs/adr/0007-value-free-boundary-rule-1.md",
        "docs/adr/0008-pure-elixir-protocol-client.md",
        "docs/adr/0009-fail-closed-supervision-and-streaming-liveness.md",
        "docs/adr/0010-exclusive-end-bound-of-com-binlog-dump-gtid.md",
        "docs/adr/0011-transaction-compression-precondition.md",
        "docs/adr/0012-collation-string-pk-weight-cursor.md",
        "docs/adr/0013-aurora-mysql-source.md"
      ],
      groups_for_modules: [
        "Pipeline and sink": [Capstan, Capstan.Sink, Capstan.Transaction, Capstan.Change],
        "Schema changes": [Capstan.SchemaChange],
        "Positions and checkpoints": [
          Capstan.Position,
          Capstan.Gtid,
          Capstan.CheckpointStore,
          Capstan.CheckpointStore.InMemory
        ],
        "Initial snapshot": [
          Capstan.SnapshotStore,
          Capstan.SnapshotStore.InMemory,
          Capstan.Snapshot.Meta,
          Capstan.Snapshot.State
        ],
        Errors: [Capstan.Error]
      ]
    ]
  end

  defp aliases do
    [
      quality: ["format --check-formatted", "credo --strict", "dialyzer"],
      audit: ["deps.unlock --check-unused", "hex.audit", "deps.audit"]
    ]
  end
end

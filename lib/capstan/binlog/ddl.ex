defmodule Capstan.Binlog.Ddl do
  @moduledoc false

  alias Capstan.Binlog.{DdlLexer, Decoder}
  alias Capstan.SchemaChange

  @typep classification ::
           {SchemaChange.kind(), binary() | nil, SchemaChange.objects(),
            SchemaChange.row_effects()}

  @spec classify(Decoder.query(), binary() | nil, String.t()) :: SchemaChange.t()
  def classify(%{error_code: 0} = query, version, gtid) do
    with {:ok, tokens} <-
           DdlLexer.tokenize(query.sql, query.sql_mode, query.client_collation, version),
         {kind, scope, objects, effects} <- statement(tokens, query.schema) do
      {schema, table} =
        case objects do
          [{schema, table} | _] -> {schema, table}
          _ -> {scope, nil}
        end

      %SchemaChange{
        gtid: gtid,
        kind: kind,
        schema: schema,
        table: table,
        objects: objects,
        row_effects: effects
      }
    else
      :unknown -> classify_unknown(gtid)
    end
  end

  def classify(_query, _version, gtid), do: classify_unknown(gtid)

  defp classify_unknown(gtid), do: %SchemaChange{gtid: gtid, kind: :unknown}

  defmacrop kw(keyword), do: quote(do: {:word, _, unquote(keyword)})

  # Recognize target-bearing constructs only. Everything else takes the
  # unknown path, with no partially parsed names on the public struct.
  @spec statement([DdlLexer.token()], binary()) :: classification() | :unknown
  defp statement([kw("CREATE"), kw("TEMPORARY"), kw("TABLE") | rest], db),
    do: create_table(rest, db)

  defp statement([kw("CREATE"), kw("TABLE") | rest], db), do: create_table(rest, db)

  defp statement([kw("DROP"), kw("TEMPORARY"), kw("TABLE") | rest], db),
    do: drop_tables(rest, db, :drop_table, [:remove])

  defp statement([kw("DROP"), kw("TABLE") | rest], db),
    do: drop_tables(rest, db, :drop_table, [:remove])

  defp statement([kw("DROP"), kw("VIEW") | rest], db),
    do: drop_tables(rest, db, :drop_view, [])

  defp statement([kw("TRUNCATE"), kw("TABLE") | rest], db), do: truncate(rest, db)
  defp statement([kw("TRUNCATE") | rest], db), do: truncate(rest, db)

  defp statement([kw("RENAME"), kw("TABLE") | rest], db) do
    with {:ok, objects} <- renames(rest, db, []) do
      {:rename_table, nil, objects, [:move]}
    end
  end

  defp statement([kw("ALTER"), kw("TABLE") | rest], db) do
    with {:ok, target, clauses} <- object(rest, db),
         {:ok, kind, objects, effects} <- alter(clauses, db) do
      {kind, nil, [target | objects], effects}
    end
  end

  defp statement([kw("CREATE"), {:word, _, type}, kw("INDEX") | rest], db)
       when type in ["UNIQUE", "FULLTEXT", "SPATIAL"],
       do: create_index(rest, db)

  defp statement([kw("CREATE"), kw("INDEX") | rest], db), do: create_index(rest, db)

  defp statement([kw("DROP"), kw("INDEX"), index, kw("ON") | rest], db) do
    with {:ok, _} <- name(index),
         {:ok, target, options} <- object(rest, db),
         {:ok, [], []} <- table_options(options, db) do
      {:drop_index, nil, [target], []}
    else
      _ -> :unknown
    end
  end

  defp statement([kw("DROP"), {:word, _, noun} | rest], _db)
       when noun in ["DATABASE", "SCHEMA"] do
    with [token] <- if_exists(rest),
         {:ok, schema} <- name(token) do
      {:drop_database, schema, :unknown, [:remove]}
    else
      _ -> :unknown
    end
  end

  defp statement([kw("CREATE"), {:word, _, noun} | rest], _db)
       when noun in ["DATABASE", "SCHEMA"] do
    with [token | _options] <- if_not_exists(rest),
         {:ok, schema} <- name(token) do
      {:create_database, schema, [], []}
    else
      _ -> :unknown
    end
  end

  defp statement([{:word, _, verb}, {:word, _, noun} | _], _db)
       when verb in ["CREATE", "ALTER", "DROP", "RENAME"] and noun in ["USER", "ROLE"],
       do: {:other, nil, [], []}

  defp statement(_, _db), do: :unknown

  defp create_table(tokens, db) do
    with {:ok, target, shape} <- object(if_not_exists(tokens), db),
         {:ok, others} <- create_shape(shape, db) do
      {:create_table, nil, [target | others], []}
    end
  end

  defp create_shape([kw("LIKE") | rest], db), do: like_source(rest, db)
  defp create_shape([{:group, [kw("LIKE") | rest]}], db), do: like_source(rest, db)

  defp create_shape([{:group, definitions} | options], db) do
    with {:ok, refs} <- referenced_tables(definitions, db),
         {:ok, members, _effects} <- table_options(options, db) do
      {:ok, refs ++ members}
    end
  end

  defp create_shape(_shape, _db), do: :unknown

  defp like_source(tokens, db) do
    with {:ok, source, []} <- object(tokens, db) do
      {:ok, [source]}
    else
      _ -> :unknown
    end
  end

  defp drop_tables(tokens, db, kind, effects) do
    with {:ok, objects, rest} <- object_list(if_exists(tokens), db, []),
         true <- drop_suffix?(rest) do
      {kind, nil, objects, effects}
    else
      _ -> :unknown
    end
  end

  defp drop_suffix?([]), do: true
  defp drop_suffix?([{:word, _, suffix}]), do: suffix in ["CASCADE", "RESTRICT"]
  defp drop_suffix?(_), do: false

  defp truncate(tokens, db) do
    with {:ok, target, []} <- object(tokens, db) do
      {:truncate, nil, [target], [:remove]}
    else
      _ -> :unknown
    end
  end

  defp renames(tokens, db, acc) do
    with {:ok, source, [kw("TO") | rest]} <- object(tokens, db),
         {:ok, target, rest} <- object(rest, db) do
      case rest do
        [:comma | more] -> renames(more, db, [target, source | acc])
        [] -> {:ok, Enum.reverse([target, source | acc])}
        _ -> :unknown
      end
    else
      _ -> :unknown
    end
  end

  defp create_index(tokens, db) do
    with [index | rest] <- tokens,
         {:ok, _} <- name(index),
         [kw("ON") | rest] <- index_type(rest),
         {:ok, target, [{:group, _columns} | _options]} <- object(rest, db) do
      {:create_index, nil, [target], []}
    else
      _ -> :unknown
    end
  end

  defp index_type([kw("USING"), _method | rest]), do: rest
  defp index_type(tokens), do: tokens

  # Partition removal and transfer syntax can use top-level commas inside a
  # single action. Parse those lists before splitting general ALTER actions.
  defp alter([{:word, _, verb}, kw("PARTITION") | rest], _db)
       when verb in ["DROP", "TRUNCATE"] do
    case partition_list(rest) do
      {:ok, []} -> {:ok, :alter_table, [], [:remove]}
      _ -> :unknown
    end
  end

  defp alter([{:word, _, verb}, kw("PARTITION") | rest], _db)
       when verb in ["DISCARD", "IMPORT"] do
    case partition_list(rest) do
      {:ok, [kw("TABLESPACE")]} -> {:ok, :alter_table, [], [tablespace_effect(verb)]}
      _ -> :unknown
    end
  end

  defp alter([kw("EXCHANGE"), kw("PARTITION"), part, kw("WITH"), kw("TABLE") | rest], db) do
    with {:ok, _} <- name(part),
         {:ok, other, options} <- object(rest, db),
         true <- exchange_suffix?(options) do
      {:ok, :alter_table, [other], [:move]}
    else
      _ -> :unknown
    end
  end

  # MySQL allows ALTER modifiers before a standalone partition or tablespace
  # action. Their commas do not make the following partition list multi-action.
  defp alter([{:word, _, option} | rest] = tokens, db) when option in ["ALGORITHM", "LOCK"] do
    case option_value(rest) do
      {:ok, _value, [:comma | more]} -> alter(more, db)
      _ -> alter_list(tokens, db)
    end
  end

  defp alter([kw("PARTITION"), kw("BY") | _], _db), do: {:ok, :alter_table, [], [:rewrite]}

  defp alter(tokens, db), do: alter_list(tokens, db)

  defp alter_list(tokens, db) do
    tokens
    |> partition_suffix([])
    |> Enum.chunk_by(&(&1 == :comma))
    |> alter_actions(db, :alter_table, [], [])
  end

  # PARTITION BY and REMOVE PARTITIONING can follow an action without a comma.
  defp partition_suffix([kw("PARTITION"), kw("BY") | _] = suffix, acc),
    do: append_partition_suffix(suffix, acc)

  defp partition_suffix([kw("REMOVE"), kw("PARTITIONING")] = suffix, acc),
    do: append_partition_suffix(suffix, acc)

  defp partition_suffix([token | rest], acc), do: partition_suffix(rest, [token | acc])
  defp partition_suffix([], acc), do: Enum.reverse(acc)

  defp append_partition_suffix(suffix, []), do: suffix
  defp append_partition_suffix(suffix, [:comma | _] = acc), do: Enum.reverse(acc, suffix)
  defp append_partition_suffix(suffix, acc), do: Enum.reverse(acc, [:comma | suffix])

  # This is MySQL's ALTER action list, whose inner commas are already grouped
  # by the lexer. An empty segment or an unsupported action refuses the whole
  # classification so a partial list cannot be mistaken for a complete one.
  defp alter_actions([action], db, kind, objects, effects) do
    with {:ok, next_kind, next_objects, next_effects} <- alter_action(action, db) do
      {:ok, alter_kind(kind, next_kind), objects ++ next_objects,
       Enum.uniq(effects ++ next_effects)}
    end
  end

  defp alter_actions([action, [:comma] | rest], db, kind, objects, effects) do
    with {:ok, next_kind, next_objects, next_effects} <- alter_action(action, db) do
      alter_actions(
        rest,
        db,
        alter_kind(kind, next_kind),
        objects ++ next_objects,
        effects ++ next_effects
      )
    end
  end

  defp alter_actions(_chunks, _db, _kind, _objects, _effects), do: :unknown

  defp alter_kind(:rename_table, _), do: :rename_table
  defp alter_kind(_, next), do: next

  defp alter_action([kw("RENAME"), kw("COLUMN") | _], _db),
    do: {:ok, :alter_table, [], [:rewrite]}

  defp alter_action([kw("RENAME"), {:word, _, type} | _], _db) when type in ["INDEX", "KEY"],
    do: {:ok, :alter_table, [], []}

  defp alter_action([kw("RENAME") | rest], db) do
    rest =
      case rest do
        [{:word, _, preposition} | more] when preposition in ["TO", "AS"] -> more
        _ -> rest
      end

    with {:ok, target, []} <- object(rest, db) do
      {:ok, :rename_table, [target], [:move]}
    else
      _ -> :unknown
    end
  end

  defp alter_action([{:word, _, verb}, kw("TABLESPACE")], _db)
       when verb in ["DISCARD", "IMPORT"],
       do: {:ok, :alter_table, [], [tablespace_effect(verb)]}

  defp alter_action([kw("DROP"), {:word, _, noun} | _], _db)
       when noun in ["PRIMARY", "FOREIGN", "INDEX", "KEY", "CHECK", "CONSTRAINT"],
       do: {:ok, :alter_table, [], []}

  defp alter_action([kw("DROP"), kw("PARTITION") | _], _db), do: :unknown

  defp alter_action([kw("DROP") | rest], _db) do
    case rest do
      [column] -> column_drop(column)
      [kw("COLUMN"), column] -> column_drop(column)
      _ -> :unknown
    end
  end

  defp alter_action([kw("ADD"), {:word, _, noun} | tail], db)
       when noun in [
              "CONSTRAINT",
              "PRIMARY",
              "UNIQUE",
              "FOREIGN",
              "INDEX",
              "KEY",
              "FULLTEXT",
              "SPATIAL",
              "CHECK"
            ] do
    with {:ok, refs} <- referenced_tables(tail, db), do: {:ok, :alter_table, refs, []}
  end

  defp alter_action([kw("ADD"), kw("PARTITION") | _], _db), do: {:ok, :alter_table, [], []}

  defp alter_action([{:word, _, verb} | rest], db) when verb in ["ADD", "CHANGE", "MODIFY"] do
    with {:ok, refs} <- referenced_tables(rest, db), do: {:ok, :alter_table, refs, [:rewrite]}
  end

  defp alter_action([kw("ALTER"), {:word, _, noun} | _], _db)
       when noun in ["COLUMN", "INDEX", "CHECK", "CONSTRAINT"],
       do: {:ok, :alter_table, [], []}

  defp alter_action([kw("CONVERT"), kw("TO"), kw("CHARACTER"), kw("SET") | _], _db),
    do: {:ok, :alter_table, [], [:rewrite]}

  defp alter_action([kw("REMOVE"), kw("PARTITIONING")], _db),
    do: {:ok, :alter_table, [], [:rewrite]}

  defp alter_action([kw("PARTITION"), kw("BY") | _], _db),
    do: {:ok, :alter_table, [], [:rewrite]}

  defp alter_action([kw("FORCE")], _db), do: {:ok, :alter_table, [], [:rewrite]}

  defp alter_action([{:word, _, verb}, kw("KEYS")], _db) when verb in ["ENABLE", "DISABLE"],
    do: {:ok, :alter_table, [], []}

  defp alter_action(tokens, db) do
    with {:ok, objects, effects} <- table_options(tokens, db),
         [_ | _] <- tokens do
      {:ok, :alter_table, objects, effects}
    else
      _ -> :unknown
    end
  end

  defp column_drop(column) do
    with {:ok, _} <- name(column), do: {:ok, :alter_table, [], [:rewrite]}
  end

  defp tablespace_effect("DISCARD"), do: :remove
  defp tablespace_effect("IMPORT"), do: :replace

  defp exchange_suffix?([]), do: true

  defp exchange_suffix?([{:word, _, qualifier}, kw("VALIDATION")]),
    do: qualifier in ["WITH", "WITHOUT"]

  defp exchange_suffix?(_), do: false

  defp partition_list([kw("ALL") | rest]), do: {:ok, rest}

  defp partition_list([token | rest]) do
    with {:ok, _} <- name(token) do
      case rest do
        [:comma | more] -> partition_list(more)
        _ -> {:ok, rest}
      end
    end
  end

  defp partition_list([]), do: :unknown

  @simple_options ~w(ALGORITHM LOCK AUTOEXTEND_SIZE AUTO_INCREMENT AVG_ROW_LENGTH CHECKSUM
    COMMENT COMPRESSION CONNECTION DELAY_KEY_WRITE ENCRYPTION ENGINE_ATTRIBUTE INSERT_METHOD
    KEY_BLOCK_SIZE MAX_ROWS MIN_ROWS PACK_KEYS PASSWORD ROW_FORMAT SECONDARY_ENGINE_ATTRIBUTE
    STATS_AUTO_RECALC STATS_PERSISTENT STATS_SAMPLE_PAGES)

  defp table_options(tokens, db), do: table_options(tokens, db, [], [])

  defp table_options([], _db, objects, effects),
    do: {:ok, Enum.reverse(objects), Enum.uniq(Enum.reverse(effects))}

  defp table_options([kw("ENGINE") | rest], db, objects, effects) do
    case option_value(rest) do
      {:ok, {:word, _, "BLACKHOLE"}, rest} ->
        table_options(rest, db, objects, [:remove | effects])

      {:ok, {:identifier, engine}, rest} ->
        effect = if String.upcase(engine, :ascii) == "BLACKHOLE", do: :remove, else: :replace
        table_options(rest, db, objects, [effect | effects])

      {:ok, :literal, rest} ->
        # MySQL accepts a string here. The lexer has already discarded it,
        # so this may be a rebuild or a conversion to a row-discarding engine.
        table_options(rest, db, objects, [:replace, :remove | effects])

      {:ok, kw("DEFAULT"), rest} ->
        table_options(rest, db, objects, [:replace, :remove | effects])

      {:ok, _engine, rest} ->
        table_options(rest, db, objects, [:replace | effects])

      :unknown ->
        :unknown
    end
  end

  defp table_options([kw("UNION") | rest], db, objects, effects) do
    with {:ok, {:group, members}, rest} <- option_value(rest),
         {:ok, tables, []} <- object_list(members, db, []) do
      table_options(rest, db, Enum.reverse(tables, objects), [:replace | effects])
    else
      _ -> :unknown
    end
  end

  defp table_options([kw("DEFAULT"), kw("CHARACTER"), kw("SET") | rest], db, objects, effects),
    do: skip_option(rest, db, objects, effects)

  defp table_options([kw("CHARACTER"), kw("SET") | rest], db, objects, effects),
    do: skip_option(rest, db, objects, effects)

  defp table_options([kw("DEFAULT"), {:word, _, option} | rest], db, objects, effects)
       when option in ["CHARSET", "COLLATE"],
       do: skip_option(rest, db, objects, effects)

  defp table_options([{:word, _, option} | rest], db, objects, effects)
       when option in ["CHARSET", "COLLATE"] or option in @simple_options,
       do: skip_option(rest, db, objects, effects)

  defp table_options([{:word, _, option}, kw("DIRECTORY") | rest], db, objects, effects)
       when option in ["DATA", "INDEX"],
       do: skip_option(rest, db, objects, effects)

  defp table_options([kw("TABLESPACE"), token | rest], db, objects, effects) do
    with {:ok, _} <- name(token) do
      tail =
        case rest do
          [kw("STORAGE"), {:word, _, value} | more] when value in ["DISK", "MEMORY"] -> more
          _ -> rest
        end

      table_options(tail, db, objects, [:replace | effects])
    end
  end

  defp table_options([kw("PARTITION"), kw("BY") | _spec], _db, objects, effects),
    do: {:ok, Enum.reverse(objects), Enum.uniq(Enum.reverse(effects))}

  defp table_options(_, _db, _objects, _effects), do: :unknown

  defp skip_option(tokens, db, objects, effects) do
    with {:ok, _value, rest} <- option_value(tokens) do
      table_options(rest, db, objects, effects)
    end
  end

  defp option_value([:equals | rest]), do: option_value(rest)
  defp option_value([:literal | rest]), do: {:ok, :literal, rest}
  defp option_value([{:word, _, _} = token | rest]), do: {:ok, token, rest}
  defp option_value([{:identifier, _} = token | rest]), do: {:ok, token, rest}
  defp option_value([{:group, _} = token | rest]), do: {:ok, token, rest}
  defp option_value(_), do: :unknown

  defp referenced_tables(tokens, db), do: referenced_tables(tokens, db, [])

  defp referenced_tables([], _db, acc), do: {:ok, Enum.reverse(acc)}

  defp referenced_tables([kw("REFERENCES") | rest], db, acc) do
    with {:ok, object, rest} <- object(rest, db) do
      referenced_tables(rest, db, [object | acc])
    end
  end

  defp referenced_tables([{:group, inside} | rest], db, acc) do
    with {:ok, objects} <- referenced_tables(inside, db) do
      referenced_tables(rest, db, Enum.reverse(objects, acc))
    end
  end

  defp referenced_tables([_ | rest], db, acc), do: referenced_tables(rest, db, acc)

  defp object_list(tokens, db, acc) do
    with {:ok, object, rest} <- object(tokens, db) do
      case rest do
        [:comma | more] -> object_list(more, db, [object | acc])
        _ -> {:ok, Enum.reverse([object | acc]), rest}
      end
    end
  end

  defp object([schema, :dot, table | rest], _db) do
    with {:ok, schema} <- name(schema), {:ok, table} <- name(table) do
      {:ok, {schema, table}, rest}
    end
  end

  defp object([table | rest], db) when byte_size(db) > 0 do
    with {:ok, table} <- name(table), true <- String.valid?(db) do
      {:ok, {:binary.copy(db), table}, rest}
    else
      _ -> :unknown
    end
  end

  defp object(_, _db), do: :unknown

  defp name({:identifier, name}) when byte_size(name) > 0, do: {:ok, name}
  defp name({:word, name, _uppercase}), do: {:ok, :binary.copy(name)}
  defp name(_), do: :unknown

  defp if_exists([kw("IF"), kw("EXISTS") | rest]), do: rest
  defp if_exists(tokens), do: tokens

  defp if_not_exists([kw("IF"), kw("NOT"), kw("EXISTS") | rest]), do: rest
  defp if_not_exists(tokens), do: tokens
end

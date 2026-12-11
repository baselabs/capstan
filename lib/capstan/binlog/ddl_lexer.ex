defmodule Capstan.Binlog.DdlLexer do
  @moduledoc false

  import Bitwise, only: [band: 2]

  @ansi_quotes 4
  @no_backslash_escapes 1_048_576
  @max_depth 64

  @type token ::
          {:word, binary(), binary()}
          | {:identifier, binary()}
          | {:group, [token()]}
          | :literal
          | :comma
          | :dot
          | :equals
          | :semicolon
          | :punctuation

  @spec tokenize(binary(), non_neg_integer() | nil, non_neg_integer() | nil, binary() | nil) ::
          {:ok, [token()]} | :unknown
  def tokenize(sql, mode, collation, version) do
    if valid_encoding?(sql, collation) do
      context = %{mode: mode, version: version_number(version), depth: 0}

      case scan(sql, context, :end, []) do
        {:ok, tokens, ""} -> statement_tokens(Enum.reverse(tokens))
        :unknown -> :unknown
      end
    else
      :unknown
    end
  end

  # One statement only: a trailing semicolon is dropped, an inner one is refused.
  defp statement_tokens(tokens) do
    tokens = if List.last(tokens) == :semicolon, do: Enum.drop(tokens, -1), else: tokens
    if :semicolon in tokens, do: :unknown, else: {:ok, tokens}
  end

  # QUERY bytes use character_set_client. In other multibyte encodings an
  # identifier character can contain an ASCII quote or backslash byte.
  defp valid_encoding?(sql, collation)
       when collation in [33, 45, 46, 83] or collation in 192..215 or collation in 224..247 or
              collation in 255..323,
       do: String.valid?(sql)

  defp valid_encoding?(sql, _collation), do: not Regex.match?(~r/[\x80-\xff]/, sql)

  defp version_number(version) when is_binary(version) do
    case Regex.run(~r/\A(\d+)\.(\d+)\.(\d+)(?:\z|[-.])/, version, capture: :all_but_first) do
      [major, minor, patch] ->
        String.to_integer(major) * 10_000 + String.to_integer(minor) * 100 +
          String.to_integer(patch)

      nil ->
        nil
    end
  end

  defp version_number(nil), do: nil

  defguardp word_byte(byte)
            when byte in ?a..?z or byte in ?A..?Z or byte in ?0..?9 or byte in [?_, ?$] or
                   byte >= 128

  defp scan("", _context, :end, acc), do: {:ok, acc, ""}
  defp scan("", _context, _stop, _acc), do: :unknown
  defp scan(<<?), rest::binary>>, _context, :paren, acc), do: {:ok, acc, rest}
  defp scan(<<"*/", rest::binary>>, _context, :comment, acc), do: {:ok, acc, rest}
  defp scan(<<"*/", _::binary>>, _context, _stop, _acc), do: :unknown
  defp scan(<<?), _::binary>>, _context, _stop, _acc), do: :unknown
  defp scan(<<0, _::binary>>, _context, _stop, _acc), do: :unknown

  defp scan(<<byte, rest::binary>>, ctx, stop, acc) when byte in [9, 10, 11, 12, 13, 32],
    do: scan(rest, ctx, stop, acc)

  defp scan(<<?#, rest::binary>>, ctx, stop, acc), do: scan(line_end(rest), ctx, stop, acc)

  defp scan(<<"--", byte, _::binary>> = sql, ctx, stop, acc) when byte <= 32 or byte == 127,
    do: scan(line_end(sql), ctx, stop, acc)

  defp scan(<<"/*!", _::binary>>, _ctx, :comment, _acc), do: :unknown

  defp scan(<<"/*!", body::binary>>, ctx, stop, acc) do
    # Expand the executable body into the surrounding token stream. A comment
    # that crosses a parenthesis boundary is ambiguous to this classifier.
    with {:ok, tokens, rest} <- executable(body, ctx, acc) do
      scan(rest, ctx, stop, tokens)
    end
  end

  defp scan(<<"/*", body::binary>>, ctx, stop, acc) do
    with {:ok, rest} <- skip_comment(body) do
      scan(rest, ctx, stop, acc)
    end
  end

  defp scan(<<?(, _::binary>>, %{depth: @max_depth}, _stop, _acc), do: :unknown

  defp scan(<<?(, rest::binary>>, ctx, stop, acc) do
    with {:ok, contents, rest} <- scan(rest, %{ctx | depth: ctx.depth + 1}, :paren, []) do
      scan(rest, ctx, stop, [{:group, Enum.reverse(contents)} | acc])
    end
  end

  defp scan(<<?`, rest::binary>>, ctx, stop, acc), do: identifier(rest, ?`, ctx, stop, acc)
  defp scan(<<?", _::binary>>, %{mode: nil}, _stop, _acc), do: :unknown

  defp scan(<<?", rest::binary>>, %{mode: mode} = ctx, stop, acc)
       when band(mode, @ansi_quotes) != 0,
       do: identifier(rest, ?", ctx, stop, acc)

  defp scan(<<quote, rest::binary>>, ctx, stop, acc) when quote in [?', ?"] do
    with {:ok, rest} <- skip_literal(rest, quote, ctx.mode) do
      scan(rest, ctx, stop, [:literal | acc])
    end
  end

  defp scan(<<byte, _::binary>> = sql, ctx, stop, acc) when word_byte(byte) do
    size = word_size(sql, 0)
    <<word::binary-size(size), rest::binary>> = sql
    scan(rest, ctx, stop, [{:word, word, String.upcase(word, :ascii)} | acc])
  end

  defp scan(<<?,, rest::binary>>, ctx, stop, acc), do: scan(rest, ctx, stop, [:comma | acc])
  defp scan(<<?., rest::binary>>, ctx, stop, acc), do: scan(rest, ctx, stop, [:dot | acc])
  defp scan(<<?=, rest::binary>>, ctx, stop, acc), do: scan(rest, ctx, stop, [:equals | acc])
  defp scan(<<?;, rest::binary>>, ctx, stop, acc), do: scan(rest, ctx, stop, [:semicolon | acc])
  defp scan(<<_, rest::binary>>, ctx, stop, acc), do: scan(rest, ctx, stop, [:punctuation | acc])

  defp word_size(<<byte, rest::binary>>, size) when word_byte(byte),
    do: word_size(rest, size + 1)

  defp word_size(_, size), do: size

  defp line_end(sql) do
    case :binary.match(sql, "\n") do
      {offset, 1} -> binary_part(sql, offset + 1, byte_size(sql) - offset - 1)
      :nomatch -> ""
    end
  end

  defp skip_comment(body) do
    case :binary.match(body, "*/") do
      {offset, 2} -> {:ok, binary_part(body, offset + 2, byte_size(body) - offset - 2)}
      :nomatch -> :unknown
    end
  end

  defp executable(body, ctx, acc) do
    pattern =
      if is_integer(ctx.version) and ctx.version >= 80_400,
        do: ~r/\A(?:[0-9]{6}(?=[\x09-\x0d ])|[0-9]{5})/,
        else: ~r/\A[0-9]{5}/

    case Regex.run(pattern, body) do
      [digits] ->
        <<_::binary-size(byte_size(digits)), rest::binary>> = body
        target = String.to_integer(digits)

        cond do
          is_nil(ctx.version) -> :unknown
          target <= ctx.version -> scan(rest, ctx, :comment, acc)
          true -> skip_inactive(rest, acc)
        end

      nil ->
        scan(body, ctx, :comment, acc)
    end
  end

  # MySQL permits one nested block comment inside an inactive version comment.
  defp skip_inactive(body, acc) do
    case :binary.match(body, ["/*", "*/"]) do
      {offset, 2} ->
        <<_::binary-size(offset), marker::binary-size(2), rest::binary>> = body
        skip_inactive_marker(marker, rest, acc)

      :nomatch ->
        :unknown
    end
  end

  defp skip_inactive_marker("*/", rest, acc), do: {:ok, acc, rest}

  defp skip_inactive_marker("/*", rest, acc) do
    with {:ok, rest} <- skip_comment(rest), do: skip_inactive(rest, acc)
  end

  defp identifier(rest, quote, ctx, stop, acc) do
    with {:ok, name, rest} <- quoted_name(rest, quote, []) do
      scan(rest, ctx, stop, [{:identifier, name} | acc])
    end
  end

  defp quoted_name(<<quote, quote, rest::binary>>, quote, acc),
    do: quoted_name(rest, quote, [quote | acc])

  defp quoted_name(<<quote, rest::binary>>, quote, acc),
    do: {:ok, acc |> Enum.reverse() |> :erlang.list_to_binary(), rest}

  defp quoted_name(<<byte, rest::binary>>, quote, acc) when byte != 0,
    do: quoted_name(rest, quote, [byte | acc])

  defp quoted_name(_, _, _), do: :unknown

  defp skip_literal(<<quote, quote, rest::binary>>, quote, mode),
    do: skip_literal(rest, quote, mode)

  defp skip_literal(<<quote, rest::binary>>, quote, _mode), do: {:ok, rest}
  defp skip_literal(<<?\\, _::binary>>, _quote, nil), do: :unknown

  defp skip_literal(<<?\\, _, rest::binary>>, quote, mode)
       when band(mode, @no_backslash_escapes) == 0,
       do: skip_literal(rest, quote, mode)

  defp skip_literal(<<_, rest::binary>>, quote, mode), do: skip_literal(rest, quote, mode)
  defp skip_literal("", _quote, _mode), do: :unknown
end

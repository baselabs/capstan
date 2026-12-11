defmodule Capstan.Binlog.DdlLexerTest do
  use ExUnit.Case, async: true

  alias Capstan.Binlog.DdlLexer

  @a {:word, "a", "A"}
  @b {:word, "b", "B"}
  @c {:word, "c", "C"}

  describe "tokens, comments and SQL modes" do
    for {label, sql, mode, tokens} <- [
          {"empty input", "", nil, []},
          {"SQL whitespace", " \t\n\v\f\ra", nil, [@a]},
          {"grouped punctuation and a trailing terminator", "f((a_1$ + 7), x.y=z);", 0,
           [
             {:word, "f", "F"},
             {:group,
              [
                {:group, [{:word, "a_1$", "A_1$"}, :punctuation, {:word, "7", "7"}]},
                :comma,
                {:word, "x", "X"},
                :dot,
                {:word, "y", "Y"},
                :equals,
                {:word, "z", "Z"}
              ]}
           ]},
          {"comment-only input", "/* ignored */", nil, []},
          {"a block comment inside an executable comment", "a /*! /* note */ , b */", nil,
           [@a, :comma, @b]},
          {"hash comment before a line break", "a # skip, c\n, b", nil, [@a, :comma, @b]},
          {"hash comment at end of input", "a#skip", nil, [@a]},
          {"dash comment before a line break", "a -- skip, c\n, b", nil, [@a, :comma, @b]},
          {"dash comment at end of input", "a-- skip", nil, [@a]},
          {"dash comment followed by a control byte", "a--" <> <<127>> <> "skip", nil, [@a]},
          {"adjacent dashes without a comment delimiter", "a--b", nil,
           [@a, :punctuation, :punctuation, @b]},
          {"backticks retain escaped identifier characters", "`a.``b c`", nil,
           [{:identifier, "a.`b c"}]},
          {"ANSI_QUOTES retains doubled double quotes in identifiers", ~S("a""b"), 4,
           [{:identifier, ~s(a"b)}]},
          {"literals discard quote escapes and apparent comment tokens", ~S('a'';/*x*/' "b""#"),
           0, [:literal, :literal]},
          {"backslash escapes retain the literal boundary", ~S('redacted\'text', a), 0,
           [:literal, :comma, @a]},
          {"NO_BACKSLASH_ESCAPES closes the literal at the next quote", ~S('redacted\', a),
           1_048_576, [:literal, :comma, @a]},
          {"a normal single-quoted literal needs no SQL mode", "'redacted'", nil, [:literal]}
        ] do
      test label do
        assert DdlLexer.tokenize(unquote(sql), unquote(mode), nil, nil) ==
                 {:ok, unquote(Macro.escape(tokens))}
      end
    end
  end

  describe "executable version comments" do
    for {label, sql, version, tokens} <- [
          {"unversioned executable comments need no source version", "a /*! , b */", nil,
           [@a, :comma, @b]},
          {"five digits at the MySQL 8.0 version boundary", "a /*!80046 , b */", "8.0.46",
           [@a, :comma, @b]},
          {"five digits above the MySQL 8.0 version boundary", "a /*!80047 , b */", "8.0.46",
           [@a]},
          {"six digits at the MySQL 8.4 version boundary", "a /*!080400 , b */",
           "8.4.0-commercial", [@a, :comma, @b]},
          {"six digits above the MySQL 8.4 version boundary", "a /*!080401 , b */", "8.4.0",
           [@a]},
          {"a fourth source version component follows the patch", "a /*!080413 , b */",
           "8.4.13.0", [@a, :comma, @b]},
          {"MySQL 8.0 consumes at most five version digits", "a /*!080400 , b */", "8.0.46",
           [@a, {:word, "0", "0"}, :comma, @b]},
          {"six version digits need a whitespace delimiter", "a /*!080400,b */", "8.4.0",
           [@a, {:word, "0", "0"}, :comma, @b]},
          {"inactive comments skip nested block comments", "a /*!99999 /* note */ , b */, c",
           "8.0.46", [@a, :comma, @c]}
        ] do
      test label do
        assert DdlLexer.tokenize(unquote(sql), 0, nil, unquote(version)) ==
                 {:ok, unquote(Macro.escape(tokens))}
      end
    end
  end

  describe "client collations" do
    for collation <- [45, 192, 224, 255] do
      test "UTF-8 identifier tokens in collation #{collation}" do
        assert DdlLexer.tokenize("réf.`Étage`", 0, unquote(collation), nil) ==
                 {:ok, [{:word, "réf", "RéF"}, :dot, {:identifier, "Étage"}]}

        assert DdlLexer.tokenize(<<255>>, 0, unquote(collation), nil) == :unknown
      end
    end

    test "ASCII can be classified without knowing the source encoding" do
      assert DdlLexer.tokenize("a", 0, 28, nil) == {:ok, [@a]}
    end

    test "multibyte bytes are ambiguous in an unsupported or unknown encoding" do
      assert DdlLexer.tokenize("réf", 0, 28, nil) == :unknown
      assert DdlLexer.tokenize("réf", 0, nil, nil) == :unknown
    end
  end

  describe "lexical refusals" do
    for {label, sql, mode, version} <- [
          {"multiple statements", "a; b;", 0, nil},
          {"a stray block-comment terminator", "a */", 0, nil},
          {"a stray closing parenthesis", "a)", 0, nil},
          {"an unclosed group", "a (b", 0, nil},
          {"a NUL outside a token", "a" <> <<0>> <> "b", 0, nil},
          {"an unclosed backtick identifier", "`a", 0, nil},
          {"a NUL inside a backtick identifier", "`a" <> <<0>> <> "b`", 0, nil},
          {"double quotes without source mode", ~S("a"), nil, nil},
          {"backslashes without source mode", ~S('redacted\'text'), nil, nil},
          {"an unclosed literal", "'redacted", 0, nil},
          {"a block comment without a terminator", "a /* note", 0, nil},
          {"an executable comment without a terminator", "a /*!80000 , b", 0, "8.0.46"},
          {"an inactive comment without a terminator", "a /*!99999 , b", 0, "8.0.46"},
          {"an inactive comment with an unclosed inner comment", "a /*!99999 /* b", 0, "8.0.46"},
          {"an inactive comment with a closed inner comment only", "a /*!99999 /* b */", 0,
           "8.0.46"},
          {"a nested active executable comment", "a /*!80000 /*! , b */ */", 0, "8.0.46"},
          {"a group crossing an executable-comment boundary", "a /*!80000 (b */ )", 0, "8.0.46"},
          {"a versioned comment without source version", "a /*!80000 , b */", 0, nil},
          {"a versioned comment with an unparseable source version", "a /*!80000 , b */", 0,
           "8.4"}
        ] do
      test label do
        assert DdlLexer.tokenize(unquote(sql), unquote(mode), nil, unquote(version)) == :unknown
      end
    end

    test "parentheses at the lexer depth limit are accepted and one more level is refused" do
      opens = String.duplicate("(", 64)
      closes = String.duplicate(")", 64)
      nested = Enum.reduce(1..64, [@a], fn _, tokens -> [{:group, tokens}] end)

      assert DdlLexer.tokenize(opens <> "a" <> closes, 0, nil, nil) == {:ok, nested}
      assert DdlLexer.tokenize("(" <> opens <> "a" <> closes <> ")", 0, nil, nil) == :unknown
    end
  end
end

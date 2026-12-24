package sqlscan

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

type test struct {
	in   string
	want Tokens
}

var (
	c  = func(t string) Token { return Token{Comment, t} }
	s  = func(t string) Token { return Token{Whitespace, t} }
	l  = func(t string) Token { return Token{Literal, t} }
	n  = func(t string) Token { return Token{Number, t} }
	p  = func(t string) Token { return Token{Punctuation, t} }
	pa = func(t string) Token { return Token{Parameter, t} }
	w  = func(t string) Token { return Token{Word, t} }
	at = func(t string) Token { return Token{AtIdentifier, t} }
	o  = func(t string) Token { return Token{Other, t} }
)

var tests = map[string][]test{
	"common": {
		// These should work with any configuration.
		{``, Tokens{}},
		{`one`, Tokens{w("one")}},
		{`one;two`, Tokens{w("one"), p(";"), w("two")}},
		{"word--cmt;\ntwo", Tokens{w("word"), c("--cmt;\n"), w("two")}},
		{"with-dash", Tokens{w("with"), p("-"), w("dash")}},
		{"with_us", Tokens{w("with_us")}},
		{`'a''b'`, Tokens{l("'a''b'")}},
		{`'a' '''\;' 'a''b'`, Tokens{l("'a'"), s(" "), l(`'''\;'`), s(" "), l(`'a''b'`)}},
		// {"-'' \t-'a''b'; -';\\''", Tokens{p("-"), l("''"), s(" \t"), p("-"), l("'a'"), l("'b'"), p(";"), s(" "), p("-"),
		// 	l("';\\'"), l("'")}},
		{`select 'one''two'`, Tokens{w("select"), s(" "), l("'one''two'")}},
		{"\"\" \t\"\\\"\"; \";\\\"\"", Tokens{l("\"\""), s(" \t"),
			l("\"\\\"\""), p(";"), s(" "), l("\";\\\"\"")}},
		{"-\"\" \t-\"\\\"\"; -\";\\\"\"", Tokens{p("-"), l("\"\""), s(" \t"), p("-"), l("\"\\\"\""), p(";"), s(" "), p("-"), l("\";\\\"\"")}},
		{`r-an-dom ";;";';'-";" -';'-`, Tokens{w("r"), p("-"), w("an"), p("-"), w("dom"), s(" "), l("\";;\""), p(";"), l("';'"), p("-"), l("\";\""), s(" "), p("-"), l("';'"), p("-")}},
		{"//", Tokens{p("/"), p("/")}},
		{"//-/-", Tokens{p("/"), p("/"), p("-"), p("/"), p("-")}},
		{"\";\"\r\n\";\" -/\";\" ", Tokens{l("\";\""), s("\r\n"), l("\";\""), s(" "), p("-"), p("/"), l("\";\""), s(" ")}},
		{"';' ';' /*;*/-/';' ", Tokens{l("';'"), s(" "), l("';'"), s(" "), c("/*;*/"), p("-"), p("/"), l("';'"), s(" ")}},
		{"/*;*/ -//*\n\t;*/ ", Tokens{c("/*;*/"), s(" "), p("-"), p("/"), c("/*\n\t;*/"), s(" ")}},
		{".5", Tokens{n(".5")}},
		{".5 0.5 30.5 40 40.13 40.15e8 40e8 .4e8 .4e20", Tokens{n(".5"), s(" "), n("0.5"), s(" "),
			n("30.5"), s(" "), n("40"), s(" "), n("40.13"), s(" "), n("40.15e8"), s(" "), n("40e8"), s(" "),
			n(".4e8"), s(" "), n(".4e20")}},
		{"/* foo \n */", Tokens{c("/* foo \n */")}},
		{"'unterminated ", Tokens{l(`'unterminated `)}},
		{`"unterminated `, Tokens{l(`"unterminated `)}},
		{`'unterminated \`, Tokens{l(`'unterminated \`)}},
		{`"unterminated \"`, Tokens{l(`"unterminated \"`)}},
		{".@", Tokens{p("."), p("@")}},
		{".@ ", Tokens{p("."), p("@"), s(" ")}},
		{"7ee", Tokens{n("7"), w("ee")}},
		{"7ee ", Tokens{n("7"), w("ee"), s(" ")}},
		{"7eg", Tokens{n("7"), w("eg")}},
		{"7eg ", Tokens{n("7"), w("eg"), s(" ")}},
		{"/* foo ", Tokens{c("/* foo ")}},
		{"7e8 ", Tokens{n("7e8"), s(" ")}},
		{"7e8", Tokens{n("7e8")}},
		{"7.0e", Tokens{n("7.0"), w("e")}},
		{"7.0e ", Tokens{n("7.0"), w("e"), s(" ")}},
		{"eèҾ ҾeèҾ", Tokens{w("eèҾ"), s(" "), w("ҾeèҾ")}},
		{"⁖ +⁖ +⁖*", Tokens{p("⁖"), s(" "), p("+"), p("⁖"), s(" "), p("+"), p("⁖"), p("*")}},
		{"๒", Tokens{w("๒")}},
		{"๒ ", Tokens{w("๒"), s(" ")}},
		{"๒⎖๒ ", Tokens{w("๒⎖๒"), s(" ")}},
		{"⎖๒ ", Tokens{w("⎖๒"), s(" ")}},
		{".a", Tokens{p("."), w("a")}},
		{".@", Tokens{p("."), p("@")}},
		{".๒", Tokens{p("."), w("๒")}},
		{"-- comment w/o end", Tokens{c("-- comment w/o end")}},
		{"a\u2008b", Tokens{w("a"), s("\u2008"), w("b")}},
		{"a \u2008b", Tokens{w("a"), s(" \u2008"), w("b")}},
		{"a\u2008 b", Tokens{w("a"), s("\u2008 "), w("b")}},
		{".", Tokens{p(".")}},
		{"๒๒", Tokens{w("๒๒")}},
		{"3e๒๒๒", Tokens{n("3"), w("e๒๒๒")}},
		{"3.7", Tokens{n("3.7")}},
		{"3.7e19", Tokens{n("3.7e19")}},
		{"3.7e2", Tokens{n("3.7e2")}},
		{"😀", Tokens{w("😀")}},
		{"\x00", Tokens{o("\x00")}},
		{"\x00\x01\x7f", Tokens{o("\x00"), o("\x01"), o("\x7f")}},
		{"a\x00b", Tokens{w("a"), o("\x00"), w("b")}},
		{"a\x00\x01\x7fb", Tokens{w("a"), o("\x00"), o("\x01"), o("\x7f"), w("b")}},
		{"\u0300", Tokens{p("\u0300")}},
		{"-- c52\n", Tokens{c("-- c52\n")}},
		{"z'no prefix'", Tokens{w("z"), l("'no prefix'")}},
		{"a z", Tokens{w("a"), s(" "), w("z")}},
	},

	"postgresql": {
		{"#foo\n", Tokens{p("#"), w("foo"), s("\n")}},
		{"?\n", Tokens{p("?"), s("\n")}},
		{"$17$8", Tokens{pa("$17"), pa("$8")}},
		{"U&'d\\0061t\\+000061' ", Tokens{l("U&'d\\0061t\\+000061'"), s(" ")}},
		{"0x1f x'1f' X'1f'", Tokens{n("0"), w("x1f"), s(" "), w("x"), l("'1f'"), s(" "), w("X"), l("'1f'")}},
		{"0b01 b'010' B'110'", Tokens{n("0"), w("b01"), s(" "), w("b"), l("'010'"), s(" "), w("B"), l("'110'")}},
		{"$$footext$$ ", Tokens{l("$$footext$$"), s(" ")}},
		{"$$foo!text$$", Tokens{l("$$foo!text$$")}},
		{"$q$foo$$text$q$ ", Tokens{l("$q$foo$$text$q$"), s(" ")}},
		{"$q$foo$$text$q$ ", Tokens{l("$q$foo$$text$q$"), s(" ")}},
		{"$$", Tokens{p("$"), p("$")}},
		{"$$ ", Tokens{p("$"), p("$"), s(" ")}},
		{"$q$ ", Tokens{p("$"), w("q"), p("$"), s(" ")}},
		{"$ҾeèҾ$ $ DLa 32498 $ҾeèҾ$$", Tokens{l("$ҾeèҾ$ $ DLa 32498 $ҾeèҾ$"), p("$")}},
		{"$ҾeèҾ$ $ DLa 32498 $ҾeèҾ$", Tokens{l("$ҾeèҾ$ $ DLa 32498 $ҾeèҾ$")}},
		{"$foo-$bar$foo-$ ", Tokens{p("$"), w("foo"), p("-"), p("$"), w("bar"), p("$"), w("foo"), p("-"), p("$"), s(" ")}},
		{"n'mysql only'", Tokens{w("n"), l("'mysql only'")}},
		{"_utf8'mysql only'", Tokens{w("_utf8"), l("'mysql only'")}},
		{"=@:?", Tokens{p("="), p("@"), p(":"), p("?")}},
		{"n'martha''s family' ", Tokens{w("n"), l("'martha''s family'"), s(" ")}},
		{"q'!martha''s family!' ", Tokens{w("q"), l("'!martha''s family!'"), s(" ")}},
		{"nq'!martha''s family!' ", Tokens{w("nq"), l("'!martha''s family!'"), s(" ")}},
		{"3.7E9f ", Tokens{n("3.7E9"), w("f"), s(" ")}},
		{"3.7D ", Tokens{n("3.7"), w("D"), s(" ")}},
		{"3d ", Tokens{n("3"), w("d"), s(" ")}},
		{"3.7E11F ", Tokens{n("3.7E11"), w("F"), s(" ")}},
		{"@foo$ ", Tokens{p("@"), w("foo"), p("$"), s(" ")}},
		{"f#o@o$ ", Tokens{w("f"), p("#"), w("o"), p("@"), w("o"), p("$"), s(" ")}},
		{"#foo ", Tokens{p("#"), w("foo"), s(" ")}},
		{"foo$ ", Tokens{w("foo"), p("$"), s(" ")}},
		{"foo@ ", Tokens{w("foo"), p("@"), s(" ")}},
		{"foo# ", Tokens{w("foo"), p("#"), s(" ")}},
		{"_foo ", Tokens{w("_foo"), s(" ")}},
		{"E'martha''s family' ", Tokens{l("E'martha''s family'"), s(" ")}},
		{"E'martha\\'s family' ", Tokens{l("E'martha\\'s family'"), s(" ")}},
		{"E'back \\ slash' ", Tokens{l("E'back \\ slash'"), s(" ")}},
	},

	"sqlite": {
		{"select ?,?123,:one,@two,$456", Tokens{
			w("select"), s(" "), pa("?"), p(","), pa("?123"), p(","), pa(":one"), p(","), pa("@two"), p(","), pa("$456"),
		}},
	},

	"mysql": {
		{"-# /# #;\n\tfoo", Tokens{p("-"), c("# /# #;\n"), s("\t"), w("foo")}},
		{"'#;', \"#;\", -# /# #;\n\tfoo", Tokens{l("'#;'"), p(","), s(" "), l("\"#;\""), p(","), s(" "), p("-"), c("# /# #;\n"), s("\t"), w("foo")}},
		{"??", Tokens{pa("?"), pa("?")}},
		{"$5", Tokens{p("$"), n("5")}},
		{"U&'d\\0061t\\+000061' ", Tokens{w("U"), p("&"), l("'d\\0061t\\+000061'"), s(" ")}},
		{"0x1f x'1f' X'1f'", Tokens{n("0x1f"), s(" "), n("x'1f'"), s(" "), n("X'1f'")}},
		{"0b01 b'010' B'110'", Tokens{n("0b01"), s(" "), n("b'010'"), s(" "), n("B'110'")}},
		{"0b01", Tokens{n("0b01")}},
		{"0x01", Tokens{n("0x01")}},
		{"x'1f&", Tokens{n("x'1f"), p("&")}},
		{"b'17", Tokens{n("b'1"), n("7")}},
		{"$$footext$$ ", Tokens{p("$"), p("$"), w("footext"), p("$"), p("$"), s(" ")}},
		{"b'10", Tokens{n("b'10")}},
		{"x'1f", Tokens{n("x'1f")}},
		{"n'national charset'", Tokens{l("n'national charset'")}},
		{"_utf8'redundent'", Tokens{l("_utf8'redundent'")}},
		{"=@:$", Tokens{p("="), p("@"), p(":"), p("$")}},
		{"n'martha''s family' ", Tokens{l("n'martha''s family'"), s(" ")}},
		{"q'!martha''s family!' ", Tokens{w("q"), l("'!martha''s family!'"), s(" ")}},
		{"nq'!martha''s family!' ", Tokens{w("nq"), l("'!martha''s family!'"), s(" ")}},
		{"@foo$ ", Tokens{p("@"), w("foo"), p("$"), s(" ")}},
		{"f#o@o$ ", Tokens{w("f"), c("#o@o$ ")}},
		{"#foo ", Tokens{c("#foo ")}},
		{"foo$ ", Tokens{w("foo"), p("$"), s(" ")}},
		{"foo@ ", Tokens{w("foo"), p("@"), s(" ")}},
		{"foo# ", Tokens{w("foo"), c("# ")}},
		{"_foo ", Tokens{w("_foo"), s(" ")}},
		{":名前)", Tokens{p(":"), w("名前"), p(")")}},
		{"'' \t'\\''; ';\\''", Tokens{l("''"), s(" \t"), l("'\\''"), p(";"), s(" "), l("';\\''")}},
		{"-'' \t-'\\''; -';\\''", Tokens{p("-"), l("''"), s(" \t"), p("-"), l("'\\''"), p(";"), s(" "), p("-"), l("';\\''")}},
	},

	"mssql": {
		{"@foo$ ", Tokens{at("@foo$"), s(" ")}},
		{"f#o@o$ ", Tokens{at("f#o@o$"), s(" ")}},
		{"#foo ", Tokens{at("#foo"), s(" ")}},
		{"foo$ ", Tokens{at("foo$"), s(" ")}},
		{"foo@ ", Tokens{at("foo@"), s(" ")}},
		{"foo# ", Tokens{at("foo#"), s(" ")}},
		{"_foo ", Tokens{w("_foo"), s(" ")}},
		{"'martha''s family' ", Tokens{l("'martha''s family'"), s(" ")}},
		{"n'martha''s family' ", Tokens{l("n'martha''s family'"), s(" ")}},
		{"N'martha''s family' ", Tokens{l("N'martha''s family'"), s(" ")}},
		{"@foo ", Tokens{pa("@foo"), s(" ")}},
		{"@", Tokens{p("@")}},
		{"@ ", Tokens{p("@"), s(" ")}},
		{"@8", Tokens{at("@8")}},
		{"@8 ", Tokens{at("@8"), s(" ")}},
		{"@88", Tokens{at("@88")}},
		{"@88 ", Tokens{at("@88"), s(" ")}},
		{"@foo$b", Tokens{at("@foo$b")}},
		{"@foo$b ", Tokens{at("@foo$b"), s(" ")}},
	},

	"oracle": {
		{"'martha''s family' ", Tokens{l("'martha''s family'"), s(" ")}},
		{"n'martha''s family' ", Tokens{l("n'martha''s family'"), s(" ")}},
		{"N'martha''s family' ", Tokens{l("N'martha''s family'"), s(" ")}},
		{"q'!martha's family!' ", Tokens{l("q'!martha's family!'"), s(" ")}},
		{"q'<martha's >< family>' ", Tokens{l("q'<martha's >< family>'"), s(" ")}},
		{"Nq'(martha's )( family)' ", Tokens{l("Nq'(martha's )( family)'"), s(" ")}},
		{"Q'{martha's  family}' ", Tokens{l("Q'{martha's  family}'"), s(" ")}},
		{"nq'[martha's  family]' ", Tokens{l("nq'[martha's  family]'"), s(" ")}},
		{"nq' martha''s  family ' ", Tokens{w("nq"), l("' martha''s  family '"), s(" ")}},
		{"Q' martha''s  family ' ", Tokens{w("Q"), l("' martha''s  family '"), s(" ")}},
		{"3.7E9f ", Tokens{n("3.7E9f"), s(" ")}},
		{"3.7D ", Tokens{n("3.7D"), s(" ")}},
		{"3d ", Tokens{n("3d"), s(" ")}},
		{"3.7E11F ", Tokens{n("3.7E11F"), s(" ")}},
		{":foo ", Tokens{pa(":foo"), s(" ")}},
		{": ", Tokens{p(":"), s(" ")}},
		{":3 ", Tokens{p(":"), n("3"), s(" ")}},
		{"@foo ", Tokens{p("@"), w("foo"), s(" ")}},
		{":f ", Tokens{pa(":f"), s(" ")}},
		{":f", Tokens{pa(":f")}},
		{"::foo ", Tokens{p("::"), w("foo"), s(" ")}},
		{":::foo ", Tokens{p(":::"), w("foo"), s(" ")}},
		{"::::foo ", Tokens{p("::::"), w("foo"), s(" ")}},
	},

	"mssql-no-atword": {
		{"@foo$ ", Tokens{at("@foo$"), s(" ")}},
		{"@foo ", Tokens{at("@foo"), s(" ")}},
		{"@ ", Tokens{p("@"), s(" ")}},
		{"@8", Tokens{at("@8")}},
		{"@8 ", Tokens{at("@8"), s(" ")}},
		{"@88", Tokens{at("@88")}},
		{"@88 ", Tokens{at("@88"), s(" ")}},
		{"@", Tokens{p("@")}},
	},

	"no-comments-and-ws": {
		{``, Tokens{}},
		{` `, Tokens{}},
		{"-- comment!\nhello /* */ world", Tokens{w("hello"), w("world")}},
	},

	"named": {
		{"values (:あ, :b,:キコ,:名前)", Tokens{w("values"), s(" "), p("("),
			pa(":あ"), p(","), s(" "), pa(":b"), p(","), pa(":キコ"), p(","), pa(":名前"), p(")"),
		}},
	},
}

func TestTokenize(t *testing.T) {
	cfgs := []struct {
		name string
		cfg  Config
	}{
		{"basic", WithComment | WithWhitespace},
		{"postgresql", ConfigPostgreSQL},
		{"sqlite", ConfigSQLite},
		{"mysql", ConfigMySQL},
		{"mssql", ConfigMSSQL},
		{"oracle", ConfigOracle},

		{"named", WithComment | WithWhitespace | WithColonWord | WithColonWordUnicode},
		{"mysql-named", ConfigMySQL | WithColonWord | WithColonWordUnicode},
		{"postgres-named", ConfigPostgreSQL | WithColonWord | WithColonWordUnicode},
		{"mssql-no-atword", ConfigMSSQL &^ WithAtWord},
		{"no-comments-and-ws", 0},
	}

	for _, cfg := range cfgs {
		t.Run(cfg.name, func(t *testing.T) {
			if cfg.name != "no-comments-and-ws" {
				for _, tt := range tests["common"] {
					t.Run("common-"+tt.in, func(t *testing.T) {
						have := Collect(Tokenize(tt.in, cfg.cfg))
						if !reflect.DeepEqual(have, tt.want) {
							t.Fatalf("\nhave:\n%s\nwant:\n%s", inspect(have), inspect(tt.want))
						}
						if have.String() != tt.in {
							t.Fatalf("Tokens.String() doesn't match input\nhave: %q\nwant: %q", have.String(), tt.in)
						}
					})
				}
			}

			for _, tt := range tests[cfg.name] {
				t.Run(cfg.name+"-"+tt.in, func(t *testing.T) {
					have := Collect(Tokenize(tt.in, cfg.cfg))
					if !reflect.DeepEqual(have, tt.want) {
						t.Fatalf("\nhave:\n%s\nwant:\n%s", inspect(have), inspect(tt.want))
					}
					if cfg.name != "no-comments-and-ws" {
						if have.String() != tt.in {
							t.Fatalf("Tokens.String() doesn't match input\nhave: %q\nwant: %q", have.String(), tt.in)
						}
					}
				})
			}
		})
	}
}

// Return with token type and text as:
//
//	[Word]      [WS]   [Word]          [WS]      [Param] [WS] [Param]  [WS]
//	"fourspace" "    " "tabspacetabnl" "\t \t\n" "?"     " "  ":param" "\x01"
func inspect(t Tokens) string {
	var (
		typs = new(strings.Builder)
		vals = new(strings.Builder)
	)
	for _, tt := range t {
		var (
			text = strconv.Quote(tt.Text)
			typ  = tt.Type.String()
		)
		switch tt.Type {
		case Whitespace:
			typ = "WS"
		case Punctuation:
			typ = "P"
		case Parameter:
			typ = "Param"
		}

		fmt.Fprintf(typs, "[%s] ", typ)
		fmt.Fprintf(vals, "%s ", text)

		lt, lv := len(typ)+2, utf8.RuneCountInString(text)
		if lt > lv {
			for range lt - lv {
				vals.WriteByte(' ')
			}
		} else {
			for range lv - lt {
				typs.WriteByte(' ')
			}
		}
	}
	typs.Grow(vals.Len() + 2)
	typs.WriteByte('\n')
	typs.WriteString(vals.String())
	typs.WriteByte('\n')
	return typs.String()
}

var bench = `
-- analyze
select pid, relname, phase, 'ANALYZE' as command, jsonb_build_object(
	'sample_blks_total',         sample_blks_total,
	'sample_blks_scanned',       sample_blks_scanned,
	'ext_stats_total',           ext_stats_total,
	'ext_stats_computed',        ext_stats_computed,
	'child_tables_total',        child_tables_total,
	'child_tables_done',         child_tables_done,
	'current_child_table_relid', current_child_table_relid
) as status
from pg_stat_progress_analyze
join pg_stat_all_tables using(relid)

-- basebackup
union select pid, 'n/a' as relname, phase, 'n/a' as command, jsonb_build_object(
	'backup_total',         backup_total,
	'backup_streamed',      backup_streamed,
	'tablespaces_total',    tablespaces_total,
	'tablespaces_streamed', tablespaces_streamed
) as status
from pg_stat_progress_basebackup

-- cluster
union select pid, relname, phase, 'CLUSTER' as command, jsonb_build_object(
	'heap_tuples_scanned', heap_tuples_scanned,
	'heap_tuples_written', heap_tuples_written,
	'heap_blks_total',     heap_blks_total,
	'heap_blks_scanned',   heap_blks_scanned,
	'index_rebuild_count', index_rebuild_count
) as status
from pg_stat_progress_cluster
join pg_stat_all_tables using(relid)

-- copy
union select pid, relname, 'n/a' as phase, command, jsonb_build_object(
	'type',             type,
	'bytes_processed',  bytes_processed,
	'bytes_total',      bytes_total,
	'tuples_processed', tuples_processed,
	'tuples_excluded',  tuples_excluded,
	'tuples_skipped',   tuples_skipped
) as status
from pg_stat_progress_copy
join pg_stat_all_tables using(relid)

-- create_index
union select pid, relname, phase, command, jsonb_build_object(
	'lockers_total',      lockers_total,
	'lockers_done',       lockers_done,
	'current_locker_pid', current_locker_pid,
	'blocks_total',       blocks_total,
	'blocks_done',        blocks_done,
	'tuples_total',       tuples_total,
	'tuples_done',        tuples_done,
	'partitions_total',   partitions_total,
	'partitions_done',    partitions_done
) as status
from pg_stat_progress_create_index
join pg_stat_all_tables using(relid)

-- vacuum
union select pid, relname, phase, 'VACUUM' as command, jsonb_build_object(
	'heap_blks_total',      heap_blks_total,
	'heap_blks_scanned',    heap_blks_scanned,
	'heap_blks_vacuumed',   heap_blks_vacuumed,
	'index_vacuum_count',   index_vacuum_count,
	'max_dead_tuple_bytes', max_dead_tuple_bytes,
	'dead_tuple_bytes',     dead_tuple_bytes,
	'num_dead_item_ids',    num_dead_item_ids,
	'indexes_total',        indexes_total,
	'indexes_processed',    indexes_processed
) as status
from pg_stat_progress_vacuum
join pg_stat_all_tables using(relid)
`

func BenchmarkTokenize(b *testing.B) {
	cfg := ConfigPostgreSQL //&^ (WithComment | WithWhitespace)
	b.Run("full", func(b *testing.B) {
		for b.Loop() {
			for t := range Tokenize(bench, cfg) {
				_ = t
			}
		}
	})
	b.Run("up to union", func(b *testing.B) {
		for b.Loop() {
			for t := range Tokenize(bench, cfg) {
				if t.Type == Word && t.Text == "union" {
					break
				}
			}
		}
	})
	b.Run("tag", func(b *testing.B) {
		for b.Loop() {
			for t := range Tokenize(bench, cfg) {
				if t.Type == Word {
					break
				}
			}
		}
	})
}

func FuzzTokenize(f *testing.F) {
	f.Add(bench)
	for _, test := range tests {
		for _, s := range test {
			f.Add(s.in)
		}
	}

	f.Fuzz(func(t *testing.T, sql string) {
		tokens := Collect(Tokenize(sql, ConfigPostgreSQL))
		if s := tokens.String(); s != sql {
			t.Errorf("tokens.String() does not equal input\ninput:  %q\nstring: %q", sql, s)
		}
	})
}

func BenchmarkTokensString(b *testing.B) {
	cfg := ConfigPostgreSQL //&^ (WithComment | WithWhitespace)
	tokens := Collect(Tokenize(bench, cfg))
	b.ResetTimer()
	for b.Loop() {
		_ = tokens.String()
	}
}

func BenchmarkCollect(b *testing.B) {
	cfg := ConfigPostgreSQL //&^ (WithComment | WithWhitespace)
	for b.Loop() {
		_ = Collect(Tokenize(bench, cfg))
	}
}

// Copied from https://github.com/arp242/sqlscan; commit e3687e1

// Package sqlscan tokenizes SQL queries.
package sqlscan

import (
	"iter"
	"strings"
	"unicode"
	"unicode/utf8"
)

type TokenType int

func (s TokenType) String() string {
	switch s {
	case Comment:
		return "Comment"
	case Whitespace:
		return "Whitespace"
	case Literal:
		return "Literal"
	case Number:
		return "Number"
	case Punctuation:
		return "Punctuation"
	case Word:
		return "Word"
	case Parameter:
		return "Parameter"
	case AtIdentifier:
		return "AtIdentifier"
	case Other:
		return "Other"
	default:
		return "«unknown sqlscan.TokenType»"
	}
}

const (
	Comment      TokenType = iota // Any comment, including comment markers.
	Whitespace                    // Any sequence of consecutive whitespace.
	Literal                       // Any string, including delimiters.
	Number                        // Any numeric value (int, float, money).
	Punctuation                   // Exactly one punctuation character.
	Word                          // Any unquoted word.
	Parameter                     // Any prepared query parameter: ?, ?1, $1, @name, :name
	AtIdentifier                  // _baz @fo$o @@b#ar #foo ##b@ar in MS-SQL Server, used for many things
	Other                         // Control characters
)

// Configuration options.
const (
	WithWhitespace             = Config(1 << iota) // Whitespace
	WithComment                                    // Comments (of any type)
	WithDollarNumber                               // $7 as Parameter (PostgreSQL)
	WithDollarQuote                                // $q$ stuff $q$ and $$stuff$$ quoting (PostgreSQL)
	WithUAmpPrefix                                 // U&"\0441\043B\043E\043D" (PostgreSQL)
	WithEscapedString                              // [eE]'...' (PostgreSQL)
	WithQuestionMark                               // ? as Parameter (MySQL, SQLite)
	WithQuestionNumber                             // ?1 as Parameter (SQLite)
	WithHashComment                                // # as Comment (MySQL)
	WithHexNumber                                  // 0xa0, x'af', X'AF' (MySQL)
	WithBinaryNumber                               // 0b01, b'01', B'01' (MySQL)
	WithCharsetLiteral                             // _latin1'string', n'string' (MySQL)
	WithLiteralBackslashEscape                     // 'escape \' quote' (MySQL by default, PostgreSQL optional)
	WithMoneyConstant                              // $10 $10.32 (MS-SQL)
	WithAtWord                                     // @foo (MS-SQL)
	WithAtIdentifier                               // _baz @fo$o @@b#ar #foo ##b@ar(MS-SQL)
	WithNotionalString                             // [nN]'...''...' (Oracle, MS-SQL)
	WithDeliminatedString                          // [nN]?[qQ]'DELIM .... DELIM' (Oracle)
	WithTypedNumber                                // nn.nnEnn[fFdD] (Oracle)
	WithColonWord                                  // :word as Parameter (named parameters, Oracle)
	WithColonWordUnicode                           // :word with unicode as Parameter (sqlx)
)

// Pre-defined configurations for various SQL implementations.
const (
	ConfigPostgreSQL = WithComment | WithWhitespace | WithDollarNumber | WithDollarQuote | WithUAmpPrefix | WithEscapedString
	ConfigSQLite     = WithComment | WithWhitespace | WithQuestionMark | WithQuestionNumber | WithDollarNumber | WithAtWord | WithColonWord | WithColonWordUnicode
	ConfigOracle     = WithComment | WithWhitespace | WithNotionalString | WithDeliminatedString | WithTypedNumber | WithColonWord
	ConfigMySQL      = WithComment | WithWhitespace | WithQuestionMark | WithHashComment | WithHexNumber | WithBinaryNumber | WithCharsetLiteral | WithLiteralBackslashEscape
	ConfigMSSQL      = WithComment | WithWhitespace | WithNotionalString | WithHexNumber | WithMoneyConstant | WithAtWord | WithAtIdentifier
)

type Token struct {
	Type TokenType
	Text string
}

// Config specifies the behaviour of Tokenize as relates to behaviour that
// differs between SQL implementations.
type Config uint64

func (c Config) Has(flag Config) bool { return c&flag != 0 }

type Tokens []Token

func (ts Tokens) String() string {
	if len(ts) == 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(len(ts) * 8)
	for _, t := range ts {
		b.WriteString(t.Text)
	}
	return b.String()
}

// Collect values from the [Tokenize] iterator into a new Tokens slice.
//
// This is similar to [slices.Collect], but returns a [Tokens] type and uses a
// more reasonable initial slice cap.
func Collect(seq iter.Seq[Token]) Tokens {
	// Even a minimal query like "select 1 from tbl" is 7 tokens, a minimal
	// query with a "where" is 15. For all practical purposes, 32 should be a
	// reasonably initial size that won't waste too much memory for the
	// overwhelming majority of use cases (relying purely on append would
	// probably waste more).
	tokens := make(Tokens, 0, 16)
	for t := range seq {
		tokens = append(tokens, t)
	}
	return tokens
}

// Tokenize an SQL string.
func Tokenize(s string, config Config) iter.Seq[Token] {
	var (
		tokenStart, firstDollarEnd, i int
		runeDelim                     rune
		charDelim                     byte
	)
	return func(yield func(Token) bool) {
		token := func(t TokenType) bool {
			if i-tokenStart == 0 {
				return false // Should never be called.
			}
			if (!config.Has(WithComment) && t == Comment) || (!config.Has(WithWhitespace) && t == Whitespace) {
				tokenStart = i
				return true
			}
			r := yield(Token{
				Type: t,
				Text: s[tokenStart:i],
			})
			tokenStart = i
			return r
		}

	BaseState:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '/':
				if i < len(s) && s[i] == '*' {
					goto CStyleComment
				}
				if !token(Punctuation) {
					return
				}
			case '\'':
				if config.Has(WithLiteralBackslashEscape) {
					goto EscapedSingleQuoteString
				}
				goto SingleQuoteString
			case '"':
				goto DoubleQuoteString
			case '-':
				if i < len(s) && s[i] == '-' {
					goto SkipToEOL
				}
				if !token(Punctuation) {
					return
				}
			case '#':
				if config.Has(WithHashComment) {
					goto SkipToEOL
				}
				if config.Has(WithAtIdentifier) {
					goto AtIdentifier
				}
				if !token(Punctuation) {
					return
				}
			case '@':
				if config.Has(WithAtWord) {
					goto AtWordStart
				} else if config.Has(WithAtIdentifier) {
					goto AtIdentifier
				} else {
					if !token(Punctuation) {
						return
					}
				}
			case '?':
				if config.Has(WithQuestionNumber) {
					goto QuestionMark
				}
				if config.Has(WithQuestionMark) {
					if !token(Parameter) {
						return
					}
				} else {
					if !token(Punctuation) {
						return
					}
				}
			case ' ', '\n', '\r', '\t', '\b', '\v', '\f':
				goto Whitespace
			case '.':
				goto PossibleNumber
			case ':':
				if config.Has(WithColonWord) {
					goto ColonWordStart
				}
				if !token(Punctuation) {
					return
				}
			case '~', '`', '!', '%', '^', '&', '*', '(', ')', '+', '=', '{', '}', '[', ']',
				'|', '\\', '<', '>', ',', ';':
				if !token(Punctuation) {
					return
				}
			case '$':
				// $1
				// $seq$ stuff $seq$
				// $$stuff$$
				if config.Has(WithDollarQuote) || config.Has(WithDollarNumber) {
					goto Dollar
				}
				if !token(Punctuation) {
					return
				}
			case 'U':
				// U&'d\0061t\+000061'
				if config.Has(WithUAmpPrefix) && i+1 < len(s) && s[i] == '&' && s[i+1] == '\'' {
					i += 2
					goto SingleQuoteString
				}
				goto Word
			case 'x', 'X':
				// X'1f' x'1f'
				if config.Has(WithHexNumber) && i < len(s) && s[i] == '\'' {
					i++
					goto QuotedHexNumber
				}
				goto Word
			case 'b', 'B':
				if config.Has(WithBinaryNumber) && i < len(s) && s[i] == '\'' {
					i++
					goto QuotedBinaryNumber
				}
				goto Word
			case 'n', 'N':
				if config.Has(WithNotionalString) && i < len(s)-1 {
					switch s[i] {
					case 'q', 'Q':
						if config.Has(WithDeliminatedString) && i < len(s)-2 && s[i+1] == '\'' {
							i += 2
							goto DeliminatedString
						}
					case '\'':
						i++
						goto SingleQuoteString
					}
				}
				goto Word
			case 'e', 'E':
				if config.Has(WithEscapedString) && i < len(s)-1 {
					if s[i] == '\'' {
						i++
						goto EscapedSingleQuoteString
					}
				}
				goto Word
			case 'q', 'Q':
				if config.Has(WithDeliminatedString) && i < len(s) && s[i] == '\'' {
					i++
					goto DeliminatedString
				}
				goto Word
			case 'a' /*b*/, 'c', 'd' /*'e'*/, 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				/*n*/ 'o', 'p' /*q*/, 'r', 's', 't', 'u', 'v', 'w' /*x*/, 'y', 'z',
				'A' /*B*/, 'C', 'D' /*'E'*/, 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				/*N*/ 'O', 'P' /*Q*/, 'R', 'S', 'T' /*U*/, 'V', 'W' /*X*/, 'Y', 'Z',
				'_':
				// This covers the entire alphabet except specific letters that have
				// been handled above. This case is actually just a performance
				// hack: if there were a letter missing it would be caught below by
				// unicode.IsLetter()
				goto Word
			case '0':
				if config.Has(WithHexNumber) && i < len(s) && s[i] == 'x' {
					i++
					goto HexNumber
				}
				if config.Has(WithBinaryNumber) && i < len(s) && s[i] == 'b' {
					i++
					goto BinaryNumber
				}
				goto Number
			case /*0*/ '1', '2', '3', '4', '5', '6', '7', '8', '9':
				goto Number
			default:
				r, w := utf8.DecodeRuneInString(s[i-1:])
				switch {
				case isdigit(r):
					i += w - 1
					goto Number
				case unicode.IsPunct(r) || unicode.IsMark(r):
					i += w - 1
					if !token(Punctuation) {
						return
					}
				case unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.IsSymbol(r):
					i += w - 1
					goto Word
				case unicode.IsSpace(r):
					i += w - 1
					goto Whitespace
				default: // Only control
					i += w - 1
					if !token(Other) {
						return
					}
				}
			}
		}
		return

	CStyleComment:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '*':
				if i < len(s) && s[i] == '/' {
					i++
					if !token(Comment) {
						return
					}
					goto BaseState
				}
			}
		}
		if !token(Comment) {
			return
		}
		return

	SingleQuoteString:
		for i < len(s) {
			c := s[i]
			i++
			if c == '\'' {
				if i < len(s) && s[i] == '\'' { // ''
					i++
					continue
				}
				if !token(Literal) {
					return
				}
				goto BaseState
			}
		}
		if !token(Literal) {
			return
		}
		return

	EscapedSingleQuoteString:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '\'':
				if i < len(s) && s[i] == '\'' { // ''
					i++
					continue
				}
				if !token(Literal) {
					return
				}
				goto BaseState
			case '\\':
				if i < len(s) {
					i++
				} else {
					if !token(Literal) {
						return
					}
					return
				}
			}
		}
		if !token(Literal) {
			return
		}
		return

	DoubleQuoteString:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '"':
				if !token(Literal) {
					return
				}
				goto BaseState
			case '\\':
				if i < len(s) {
					i++
				} else {
					if !token(Literal) {
						return
					}
					return
				}
			}
		}
		if !token(Literal) {
			return
		}
		return

	SkipToEOL:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '\n':
				if !token(Comment) {
					return
				}
				goto BaseState
			}
		}
		if !token(Comment) {
			return
		}
		return

	Word:
		for i < len(s) {
			c := s[i]
			switch c {
			// Covers the entire alphabet and numbers; performance hack to avoid
			// unicode.Is* below.
			case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'_',
				'0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
				i++
				continue
			case '#', '@', '$':
				if config.Has(WithAtIdentifier) {
					goto AtIdentifier
				}
				if !token(Word) {
					return
				}
				goto BaseState
			case '\n', '\r', '\t', '\b', '\v', '\f', ' ',
				'!', '"' /*#*/ /*$*/, '%', '&' /*'*/, '(', ')', '*', '+', '-', '.', '/',
				':', ';', '<', '=', '>', '?', /*@*/
				'[', '\\', ']', '^' /*_*/, '`',
				'{', '|', '}', '~':
				// Minor optimization to avoid DecodeRuneInString
				if !token(Word) {
					return
				}
				goto BaseState
			case '\'':
				if config.Has(WithCharsetLiteral) {
					switch s[tokenStart] {
					case 'n', 'N':
						if i-tokenStart == 1 {
							i++
							goto SingleQuoteString
						}
					case '_':
						i++
						goto SingleQuoteString
					}
				}
			}
			r, w := utf8.DecodeRuneInString(s[i:])
			if unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.IsSymbol(r) {
				i += w
				continue
			}
			if !token(Word) {
				return
			}
			goto BaseState
		}
		if !token(Word) {
			return
		}
		return

	ColonWordStart:
		if i < len(s) {
			c := s[i]
			switch c {
			case ':':
				// ::word is :: word, not : :word
				i++
				for i < len(s) && s[i] == ':' {
					i++
				}
				if !token(Punctuation) {
					return
				}
				goto BaseState
			case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z':
				i++
				goto ColonWord
			case '\n', '\r', '\t', '\b', '\v', '\f', ' ',
				'!', '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', '-', '.', '/',
				/*:*/ ';', '<', '=', '>', '?', '@',
				'0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
				'[', '\\', ']', '^', '_', '`',
				'{', '|', '}', '~':
				// minor optimization to avoid DecodeRuneInString
				if !token(Punctuation) {
					return
				}
				goto BaseState
			default:
				if config.Has(WithColonWordUnicode) {
					r, w := utf8.DecodeRuneInString(s[i:])
					if unicode.IsLetter(r) {
						i += w
						goto ColonWord
					}
				}
				if !token(Punctuation) {
					return
				}
				goto BaseState
			}
		}
		if !token(Punctuation) {
			return
		}
		return

	ColonWord:
		for i < len(s) {
			c := s[i]
			switch c {
			case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
				'_':
				i++
				continue
			case '.':
				if config.Has(WithColonWordUnicode) {
					i++
					continue
				}
			case '\n', '\r', '\t', '\b', '\v', '\f', ' ',
				'!', '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', '-' /*.*/, '/',
				':', ';', '<', '=', '>', '?', '@',
				'[', '\\', ']', '^' /*_*/, '`',
				'{', '|', '}', '~':
				// minor optimization to avoid DecodeRuneInString
				if !token(Parameter) {
					return
				}
				goto BaseState
			default:
				if config.Has(WithColonWordUnicode) {
					r, w := utf8.DecodeRuneInString(s[i:])
					if unicode.IsLetter(r) || unicode.IsDigit(r) {
						i += w
						continue
					}
				}
				if !token(Parameter) {
					return
				}
				goto BaseState
			}
		}
		if !token(Parameter) {
			return
		}
		return

	AtIdentifier:
		for i < len(s) {
			c := s[i]
			switch c {
			case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
				'#', '@', '$', '_':
				i++
				continue
			default:
				if i-tokenStart == 1 {
					// # @ $ or _
					if !token(Punctuation) {
						return
					}
				} else {
					if !token(AtIdentifier) {
						return
					}
				}
				goto BaseState
			}
		}
		if i-tokenStart == 1 {
			// # @ $ or _
			if !token(Punctuation) {
				return
			}
		} else {
			if !token(AtIdentifier) {
				return
			}
		}
		return

	AtWordStart:
		if i < len(s) {
			c := s[i]
			switch c {
			case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z':
				i++
				goto AtWord
			default:
				if config.Has(WithAtIdentifier) {
					goto AtIdentifier
				}
				// @
				if !token(Punctuation) {
					return
				}
				goto BaseState
			}
		}
		// @
		if !token(Punctuation) {
			return
		}
		return

	AtWord:
		for i < len(s) {
			c := s[i]
			switch c {
			case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
				i++
				continue
			case '#', '@', '$', '_':
				if config.Has(WithAtIdentifier) {
					goto AtIdentifier
				}
				if !token(Parameter) {
					return
				}
				goto BaseState
			default:
				if !token(Parameter) {
					return
				}
				goto BaseState
			}
		}
		if !token(Parameter) {
			return
		}
		return

	PossibleNumber:
		if i < len(s) {
			c := s[i]
			switch c {
			case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
				i++
				goto NumberNoDot
			case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'\n', '\r', '\t', '\b', '\v', '\f', ' ',
				'!', '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', '-', '.', '/',
				':', ';', '<', '=', '>', '?', '@',
				'[', '\\', ']', '^', '_', '`',
				'{', '|', '}', '~':
				// minor optimization to avoid DecodeRuneInString
				if !token(Punctuation) {
					return
				}
				goto BaseState
			default:
				r, w := utf8.DecodeRuneInString(s[i:])
				if isdigit(r) {
					i += w
					goto NumberNoDot
				}
				if !token(Punctuation) { // .
					return
				}
				goto BaseState
			}
		}
		// .
		if !token(Punctuation) {
			return
		}
		return

	Number:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
				// okay
			case '.':
				goto NumberNoDot
			case 'e', 'E':
				if i < len(s) {
					switch s[i] {
					case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
						i++
						goto Exponent
					case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
						'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
						'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
						'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
						'\n', '\r', '\t', '\b', '\v', '\f', ' ',
						'!', '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', '-', '.', '/',
						':', ';', '<', '=', '>', '?', '@',
						'[', '\\', ']', '^', '_', '`',
						'{', '|', '}', '~':
						// minor optimization to avoid DecodeRuneInString
					default:
						r, w := utf8.DecodeRuneInString(s[i:])
						if isdigit(r) {
							i += w
							goto Exponent
						}
					}
				}
				i--
				if !token(Number) {
					return
				}
				goto Word
			case 'd', 'D', 'f', 'F':
				if !config.Has(WithTypedNumber) {
					i--
				}
				if !token(Number) {
					return
				}
				goto BaseState
			case 'a', 'b', 'c' /*d*/ /*e*/ /*f*/, 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C' /*D*/ /*E*/ /*F*/, 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'\n', '\r', '\t', '\b', '\v', '\f', ' ',
				'!', '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', '-' /*.*/, '/',
				':', ';', '<', '=', '>', '?', '@',
				'[', '\\', ']', '^', '_', '`',
				'{', '|', '}', '~':
				// minor optimization to avoid DecodeRuneInString
				i--
				if !token(Number) {
					return
				}
				goto BaseState
			default:
				r, w := utf8.DecodeRuneInString(s[i-1:])
				if !isdigit(r) {
					i--
					if !token(Number) {
						return
					}
					goto BaseState
				}
				i += w - 1
			}
		}
		if !token(Number) {
			return
		}
		return

	NumberNoDot:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
				// okay
			case 'e', 'E':
				if i < len(s) {
					switch s[i] {
					case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
						i++
						goto Exponent
					}
				}
				i--
				if !token(Number) {
					return
				}
				goto Word
			case 'd', 'D', 'f', 'F':
				if !config.Has(WithTypedNumber) {
					i--
				}
				if !token(Number) {
					return
				}
				goto BaseState
			case 'a', 'b', 'c' /*d*/ /*e*/ /*f*/, 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C' /*D*/ /*E*/ /*F*/, 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'\n', '\r', '\t', '\b', '\v', '\f', ' ',
				'!', '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', '-', '.', '/',
				':', ';', '<', '=', '>', '?', '@',
				'[', '\\', ']', '^', '_', '`',
				'{', '|', '}', '~':
				// minor optimization to avoid DecodeRuneInString
				i--
				if !token(Number) {
					return
				}
				goto BaseState
			default:
				r, w := utf8.DecodeRuneInString(s[i-1:])
				if !isdigit(r) {
					i--
					if !token(Number) {
						return
					}
					goto BaseState
				}
				i += w - 1
			}
		}
		if !token(Number) {
			return
		}
		return

	Exponent:
		if i < len(s) {
			c := s[i]
			i++
			switch c {
			case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
				goto ExponentConfirmed
			case 'd', 'D', 'f', 'F':
				if !config.Has(WithTypedNumber) {
					i--
				}
				if !token(Number) {
					return
				}
				goto BaseState
			case 'a', 'b', 'c' /*d*/, 'e' /*f*/, 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C' /*D*/, 'E' /*F*/, 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'\n', '\r', '\t', '\b', '\v', '\f', ' ',
				'!', '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', '-', '.', '/',
				':', ';', '<', '=', '>', '?', '@',
				'[', '\\', ']', '^', '_', '`',
				'{', '|', '}', '~':
				// minor optimization to avoid DecodeRuneInString
				i--
				if !token(Number) {
					return
				}
				goto BaseState
			default:
				r, w := utf8.DecodeRuneInString(s[i-1:])
				if !isdigit(r) {
					i--
					if !token(Number) {
						return
					}
					goto BaseState
				}
				i += w - 1
				goto ExponentConfirmed
			}
		}
		if !token(Number) {
			return
		}
		goto BaseState

	ExponentConfirmed:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
				// okay
			case 'd', 'D', 'f', 'F':
				if !config.Has(WithTypedNumber) {
					i--
				}
				if !token(Number) {
					return
				}
				goto BaseState
			case 'a', 'b', 'c' /*d*/, 'e' /*f*/, 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C' /*D*/, 'E' /*F*/, 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'\n', '\r', '\t', '\b', '\v', '\f', ' ',
				'!', '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', '-', '.', '/',
				':', ';', '<', '=', '>', '?', '@',
				'[', '\\', ']', '^', '_', '`',
				'{', '|', '}', '~':
				// minor optimization to avoid DecodeRuneInString
				i--
				if !token(Number) {
					return
				}
				goto BaseState
			default:
				r, w := utf8.DecodeRuneInString(s[i-1:])
				if !isdigit(r) {
					i--
					if !token(Number) {
						return
					}
					goto BaseState
				}
				i += w - 1
			}
		}
		if !token(Number) {
			return
		}
		return

	HexNumber:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
				'a', 'b', 'c', 'd', 'e', 'f',
				'A', 'B', 'C', 'D', 'E', 'F':
				// okay
			default:
				i--
				if !token(Number) {
					return
				}
				goto BaseState
			}
		}
		if !token(Number) {
			return
		}
		return

	BinaryNumber:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '0', '1':
				// okay
			default:
				i--
				if !token(Number) {
					return
				}
				goto BaseState
			}
		}
		if !token(Number) {
			return
		}
		return

	Whitespace:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case ' ', '\n', '\r', '\t', '\b', '\v', '\f':
				// whitespace!
			case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'!', '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', '-', '.', '/',
				':', ';', '<', '=', '>', '?', '@',
				'0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
				'[', '\\', ']', '^', '_', '`',
				'{', '|', '}', '~':
				// minor optimization to avoid DecodeRuneInString
				i--
				if !token(Whitespace) {
					return
				}
				goto BaseState
			default:
				r, w := utf8.DecodeRuneInString(s[i-1:])
				if !unicode.IsSpace(r) && !unicode.IsControl(r) {
					i--
					if !token(Whitespace) {
						return
					}
					goto BaseState
				}
				i += w - 1
			}
		}
		if !token(Whitespace) {
			return
		}
		return

	QuotedHexNumber:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
				'a', 'b', 'c', 'd', 'e', 'f',
				'A', 'B', 'C', 'D', 'E', 'F':
				// okay
			case '\'':
				if !token(Number) {
					return
				}
				goto BaseState
			default:
				i--
				if !token(Number) {
					return
				}
				goto BaseState
			}
		}
		if !token(Number) {
			return
		}
		return

	QuotedBinaryNumber:
		for i < len(s) {
			c := s[i]
			i++
			switch c {
			case '0', '1':
				// okay
			case '\'':
				if !token(Number) {
					return
				}
				goto BaseState
			default:
				i--
				if !token(Number) {
					return
				}
				goto BaseState
			}
		}
		if !token(Number) {
			return
		}
		return

	DeliminatedString:
		// We arrive here with s[i] being on the opening delimiter
		// 'Foo''Bar'
		// n'Foo'
		// q'XlsXldsaX'
		// Q'(ls)(Xldsa)'
		// Nq'(ls)(Xldsa)'
		if i < len(s) {
			c := s[i]
			i++
			switch c {
			case '(':
				charDelim = ')'
				goto DeliminatedStringCharacter
			case '<':
				charDelim = '>'
				goto DeliminatedStringCharacter
			case '[':
				charDelim = ']'
				goto DeliminatedStringCharacter
			case '{':
				charDelim = '}'
				goto DeliminatedStringCharacter
			// [{<(
			case ')', '>', '}', ']',
				'\n', '\r', '\t', '\b', '\v', '\f', ' ':
				// not a valid delimiter
				i -= 2
				if !token(Word) {
					return
				}
				i++
				goto SingleQuoteString
			case 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
				'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
				'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
				'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
				'!', '"', '#', '$', '%', '&', '\'' /*(*/ /*)*/, '*', '+', '-', '.', '/',
				':', ';' /*<*/, '=' /*>*/, '?', '@',
				/*[*/ '\\' /*]*/, '^', '_', '`',
				/*{*/ '|' /*}*/, '~':
				// minor optimzation to avoid DecodeRuneInString
				charDelim = c
				goto DeliminatedStringCharacter
			default:
				r, w := utf8.DecodeRuneInString(s[i-1:])
				if w == 1 {
					charDelim = s[i-1]
					goto DeliminatedStringCharacter
				}
				i += w - 1
				runeDelim = r
				goto DeliminatedStringRune
			}
		}
		if !token(Word) {
			return
		}
		return

	DeliminatedStringCharacter:
		for i < len(s) {
			c := s[i]
			i++
			if c == charDelim && i < len(s) && s[i] == '\'' {
				i++
				if !token(Literal) {
					return
				}
				goto BaseState
			}
		}
		if !token(Literal) {
			return
		}
		return

	DeliminatedStringRune:
		for i < len(s) {
			r, w := utf8.DecodeRuneInString(s[i:])
			i += w
			if r == runeDelim {
				if !token(Literal) {
					return
				}
				goto BaseState
			}
		}
		if !token(Literal) {
			return
		}
		return

	QuestionMark:
		if i < len(s) {
			c := s[i]
			if isdigit(rune(c)) {
				i++
				for i < len(s) {
					c := s[i]
					i++
					if isdigit(rune(c)) {
						continue
					}
					i--
					break
				}
			}
			token(Parameter)
			goto BaseState
		}
		// ?
		token(Parameter)
		return

	Dollar:
		// $1
		// $seq$ stuff $seq$
		// $$stuff$$
		firstDollarEnd = i
		if i < len(s) {
			c := s[i]
			if config.Has(WithDollarQuote) {
				if c == '$' {
					e := strings.Index(s[i+1:], "$$")
					if e == -1 {
						i = firstDollarEnd
						// $
						if !token(Punctuation) {
							return
						}
						goto BaseState
					}
					i += 3 + e
					if !token(Literal) {
						return
					}
					goto BaseState
				}
				r, w := utf8.DecodeRuneInString(s[i:])
				if unicode.IsLetter(r) {
					i += w
					for i < len(s) {
						c := s[i]
						r, w := utf8.DecodeRuneInString(s[i:])
						i++
						if c == '$' {
							endToken := s[tokenStart:i]
							e := strings.Index(s[i:], endToken)
							if e == -1 {
								i = firstDollarEnd
								// $
								if !token(Punctuation) {
									return
								}
								goto BaseState
							}
							i += e + len(endToken)
							if !token(Literal) {
								return
							}
							goto BaseState
						} else if unicode.IsLetter(r) {
							i += w - 1
							continue
						} else {
							i = firstDollarEnd
							// $
							if !token(Punctuation) {
								return
							}
							goto BaseState
						}
					}
				}
			}
			if config.Has(WithDollarNumber) && isdigit(rune(c)) {
				i++
				for i < len(s) {
					c := s[i]
					i++
					if isdigit(rune(c)) {
						continue
					}
					i--
					break
				}
				if !token(Parameter) {
					return
				}
				goto BaseState
			}
			// $
			if !token(Punctuation) {
				return
			}
			goto BaseState
		}
		// $
		if !token(Punctuation) {
			return
		}
	}
}

func isdigit(r rune) bool {
	switch r {
	case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return true
	}
	return false
}

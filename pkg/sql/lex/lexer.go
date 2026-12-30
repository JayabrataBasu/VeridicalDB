// Package lex implements the SQL lexer for VeridicalDB.
package lex

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
)

// Lexer tokenizes SQL input.
type Lexer struct {
	input   string
	pos     int  // current position
	readPos int  // next position to read
	ch      byte // current character
}

// NewLexer creates a new Lexer for the input string.
func NewLexer(input string) *Lexer {
	l := &Lexer{input: input}
	l.readChar()
	return l
}

func (l *Lexer) readChar() {
	if l.readPos >= len(l.input) {
		l.ch = 0
	} else {
		l.ch = l.input[l.readPos]
	}
	l.pos = l.readPos
	l.readPos++
}

func (l *Lexer) peekChar() byte {
	if l.readPos >= len(l.input) {
		return 0
	}
	return l.input[l.readPos]
}

func (l *Lexer) skipWhitespace() {
	for l.ch == ' ' || l.ch == '\t' || l.ch == '\n' || l.ch == '\r' {
		l.readChar()
	}
}

// skipComments skips white space and comments. It returns false if a comment
// has no end.
func (l *Lexer) skipComments() bool {
	for {
		l.skipWhitespace()
		if l.ch == '/' && l.peekChar() == '*' {
			for depth := 0; ; l.readChar() { // comments nest
				switch {
				case l.ch == 0:
					return false
				case l.ch == '/' && l.peekChar() == '*':
					l.readChar()
					depth++
				case l.ch == '*' && l.peekChar() == '/':
					l.readChar()
					depth--
				}
				if depth == 0 {
					l.readChar()
					break
				}
			}
			continue
		}
		if l.ch == '-' && l.peekChar() == '-' {
			// Skip until end of line
			for l.ch != '\n' && l.ch != 0 {
				l.readChar()
			}
			continue
		}
		return true
	}
}

// NextToken returns the next token from the input.
func (l *Lexer) NextToken() token.Token {
	start := l.pos
	if !l.skipComments() {
		return token.Token{Type: token.TOKEN_ILLEGAL, Literal: "/*", Pos: start}
	}

	var tok token.Token
	tok.Pos = l.pos

	switch l.ch {
	case 0:
		tok.Type = token.TOKEN_EOF
		tok.Literal = ""
	case ',':
		tok = token.Token{Type: token.TOKEN_COMMA, Literal: ",", Pos: l.pos}
		l.readChar()
	case ';':
		tok = token.Token{Type: token.TOKEN_SEMICOLON, Literal: ";", Pos: l.pos}
		l.readChar()
	case '(':
		tok = token.Token{Type: token.TOKEN_LPAREN, Literal: "(", Pos: l.pos}
		l.readChar()
	case ')':
		tok = token.Token{Type: token.TOKEN_RPAREN, Literal: ")", Pos: l.pos}
		l.readChar()
	case '[':
		tok = token.Token{Type: token.TOKEN_LBRACKET, Literal: "[", Pos: l.pos}
		l.readChar()
	case ']':
		tok = token.Token{Type: token.TOKEN_RBRACKET, Literal: "]", Pos: l.pos}
		l.readChar()
	case '*':
		tok = token.Token{Type: token.TOKEN_STAR, Literal: "*", Pos: l.pos}
		l.readChar()
	case '+':
		tok = token.Token{Type: token.TOKEN_PLUS, Literal: "+", Pos: l.pos}
		l.readChar()
	case '-':
		// Check for JSON operators -> and ->>
		if l.peekChar() == '>' {
			startPos := l.pos
			l.readChar() // consume -
			if l.peekChar() == '>' {
				l.readChar() // consume first >
				tok = token.Token{Type: token.TOKEN_ARROW_TEXT, Literal: "->>", Pos: startPos}
				l.readChar() // consume second >
			} else {
				tok = token.Token{Type: token.TOKEN_ARROW, Literal: "->", Pos: startPos}
				l.readChar() // consume >
			}
		} else {
			tok = token.Token{Type: token.TOKEN_MINUS, Literal: "-", Pos: l.pos}
			l.readChar()
		}
	case '.':
		if l.peekChar() != '.' {
			if isDigit(l.peekChar()) {
				tok = token.Token{Type: token.TOKEN_FLOAT, Pos: l.pos}
				tok.Literal = l.readNumber()
				return tok
			}
			tok = token.Token{Type: token.TOKEN_ILLEGAL, Literal: ".", Pos: l.pos}
			l.readChar()
			return tok
		}
		tok = token.Token{Type: token.TOKEN_ILLEGAL, Literal: "..", Pos: l.pos} // of FOR i IN 1..10
		l.readChar()
		l.readChar()
	case '#':
		// Check for JSON operators #> and #>>
		if l.peekChar() == '>' {
			startPos := l.pos
			l.readChar() // consume #
			if l.peekChar() == '>' {
				l.readChar() // consume first >
				tok = token.Token{Type: token.TOKEN_HASH_ARROW_T, Literal: "#>>", Pos: startPos}
				l.readChar() // consume second >
			} else {
				tok = token.Token{Type: token.TOKEN_HASH_ARROW, Literal: "#>", Pos: startPos}
				l.readChar() // consume >
			}
		} else {
			tok = token.Token{Type: token.TOKEN_ILLEGAL, Literal: "#", Pos: l.pos}
			l.readChar()
		}
	case '@':
		startPos := l.pos
		if l.peekChar() == '@' {
			// @@ text search match operator
			l.readChar() // consume first @
			tok = token.Token{Type: token.TOKEN_MATCH, Literal: "@@", Pos: startPos}
			l.readChar() // consume second @
		} else if l.peekChar() == '>' {
			// @> JSON contains operator
			l.readChar() // consume @
			tok = token.Token{Type: token.TOKEN_AT_GT, Literal: "@>", Pos: startPos}
			l.readChar() // consume >
		} else {
			tok = token.Token{Type: token.TOKEN_ILLEGAL, Literal: "@", Pos: l.pos}
			l.readChar()
		}
	case '?':
		// Check for JSON operators ?, ?|, ?&
		startPos := l.pos
		if l.peekChar() == '|' {
			l.readChar() // consume ?
			tok = token.Token{Type: token.TOKEN_QUESTION_OR, Literal: "?|", Pos: startPos}
			l.readChar() // consume |
		} else if l.peekChar() == '&' {
			l.readChar() // consume ?
			tok = token.Token{Type: token.TOKEN_QUESTION_AND, Literal: "?&", Pos: startPos}
			l.readChar() // consume &
		} else {
			tok = token.Token{Type: token.TOKEN_QUESTION, Literal: "?", Pos: l.pos}
			l.readChar()
		}
	case '&':
		tok = token.Token{Type: token.TOKEN_BIT_AND, Literal: "&", Pos: l.pos}
		l.readChar()
	case '|':
		// Check for || concatenation operator
		if l.peekChar() == '|' {
			startPos := l.pos
			l.readChar() // consume first |
			tok = token.Token{Type: token.TOKEN_CONCAT, Literal: "||", Pos: startPos}
			l.readChar() // consume second |
		} else {
			tok = token.Token{Type: token.TOKEN_BIT_OR, Literal: "|", Pos: l.pos}
			l.readChar()
		}
	case '/':
		tok = token.Token{Type: token.TOKEN_SLASH, Literal: "/", Pos: l.pos}
		l.readChar()
	case '=':
		tok = token.Token{Type: token.TOKEN_EQ, Literal: "=", Pos: l.pos}
		l.readChar()
	case '<':
		if l.peekChar() == '=' {
			l.readChar()
			tok = token.Token{Type: token.TOKEN_LE, Literal: "<=", Pos: l.pos - 1}
			l.readChar()
		} else if l.peekChar() == '>' {
			l.readChar()
			tok = token.Token{Type: token.TOKEN_NE, Literal: "<>", Pos: l.pos - 1}
			l.readChar()
		} else if l.peekChar() == '<' {
			tok = token.Token{Type: token.TOKEN_SHIFT_LEFT, Literal: "<<", Pos: l.pos}
			l.readChar()
			l.readChar()
		} else if l.peekChar() == '@' {
			// JSON contained by operator
			startPos := l.pos
			l.readChar() // consume <
			tok = token.Token{Type: token.TOKEN_LT_AT, Literal: "<@", Pos: startPos}
			l.readChar() // consume @
		} else {
			tok = token.Token{Type: token.TOKEN_LT, Literal: "<", Pos: l.pos}
			l.readChar()
		}
	case '>':
		if l.peekChar() == '=' {
			l.readChar()
			tok = token.Token{Type: token.TOKEN_GE, Literal: ">=", Pos: l.pos - 1}
			l.readChar()
		} else if l.peekChar() == '>' {
			tok = token.Token{Type: token.TOKEN_SHIFT_RIGHT, Literal: ">>", Pos: l.pos}
			l.readChar()
			l.readChar()
		} else {
			tok = token.Token{Type: token.TOKEN_GT, Literal: ">", Pos: l.pos}
			l.readChar()
		}
	case '!':
		if l.peekChar() == '=' {
			l.readChar()
			tok = token.Token{Type: token.TOKEN_NE, Literal: "!=", Pos: l.pos - 1}
			l.readChar()
		} else if l.peekChar() == '~' {
			l.readChar()
			tok = l.regexOperator(token.TOKEN_NOT_REGEX, token.TOKEN_NOT_REGEX_CI)
		} else {
			tok = token.Token{Type: token.TOKEN_ILLEGAL, Literal: "!", Pos: l.pos}
			l.readChar()
		}
	case '~':
		tok = l.regexOperator(token.TOKEN_REGEX, token.TOKEN_REGEX_CI)
	case '%':
		tok = token.Token{Type: token.TOKEN_PERCENT, Literal: "%", Pos: l.pos}
		l.readChar()
	case '"':
		return l.readQuotedName()
	case '$':
		tok.Pos = l.pos
		if l.peekChar() == '$' {
			// Dollar quoting $$...$$
			tok.Literal = l.readDollarQuote()
			tok.Type = token.TOKEN_DOLLAR_QUOTE
		} else {
			// Placeholder $1, $2, etc.
			tok.Literal = l.readPlaceholder()
			tok.Type = token.TOKEN_PLACEHOLDER
		}
		return tok
	case ':':
		tok.Pos = l.pos
		if l.peekChar() == '=' {
			l.readChar() // consume :
			tok = token.Token{Type: token.TOKEN_COLON_EQ, Literal: ":=", Pos: tok.Pos}
			l.readChar() // consume =
		} else if l.peekChar() == ':' {
			l.readChar()
			tok = token.Token{Type: token.TOKEN_TYPECAST, Literal: "::", Pos: tok.Pos}
			l.readChar()
		} else {
			tok = token.Token{Type: token.TOKEN_ILLEGAL, Literal: ":", Pos: l.pos}
			l.readChar()
		}
		return tok
	case '\'':
		tok.Pos = l.pos
		var closed bool
		tok.Type = token.TOKEN_STRING
		if tok.Literal, closed = l.readString(); !closed {
			tok.Type = token.TOKEN_ILLEGAL
		}
		return tok
	default:
		if (l.ch == 'E' || l.ch == 'e') && l.peekChar() == '\'' {
			l.readChar()
			tok.Type = token.TOKEN_STRING
			var ok bool
			if tok.Literal, ok = l.readEscapeString(); !ok {
				tok.Type = token.TOKEN_ILLEGAL
			}
			return tok
		}
		if isLetter(l.ch) {
			tok.Pos = l.pos
			tok.Literal = l.readIdentifier()
			tok.Type = token.LookupKeyword(tok.Literal)
			return tok
		} else if isDigit(l.ch) || (l.ch == '.' && isDigit(l.peekChar())) {
			tok.Pos = l.pos
			tok.Literal = l.readNumber()
			tok.Type = token.TOKEN_INT
			if strings.ContainsAny(tok.Literal, ".eE") {
				tok.Type = token.TOKEN_FLOAT
			}
			return tok
		} else {
			tok = token.Token{Type: token.TOKEN_ILLEGAL, Literal: string(l.ch), Pos: l.pos}
			l.readChar()
		}
	}
	return tok
}

func (l *Lexer) readIdentifier() string {
	pos := l.pos
	for isLetter(l.ch) || isDigit(l.ch) || l.ch == '_' {
		l.readChar()
	}
	return l.input[pos:l.pos]
}

func (l *Lexer) readNumber() string {
	pos := l.pos
	for isDigit(l.ch) {
		l.readChar()
	}
	if l.ch == '.' && isDigit(l.peekChar()) {
		l.readChar()
		for isDigit(l.ch) {
			l.readChar()
		}
	}
	if l.ch == 'e' || l.ch == 'E' {
		digits := l.readPos
		if digits < len(l.input) && (l.input[digits] == '+' || l.input[digits] == '-') {
			digits++
		}
		if digits < len(l.input) && isDigit(l.input[digits]) {
			for l.pos < digits || isDigit(l.ch) {
				l.readChar()
			}
		}
	}
	return l.input[pos:l.pos]
}

// regexOperator reads ~ or ~*.
func (l *Lexer) regexOperator(plain, caseInsensitive token.TokenType) token.Token {
	tok := token.Token{Type: plain, Pos: l.pos}
	l.readChar()
	if l.ch == '*' {
		tok.Type = caseInsensitive
		l.readChar()
	}
	tok.Literal = tok.Type.String()
	return tok
}

// readQuotedName reads a name in double quotes, which may be any word and
// contain any character except a dot: names are joined with dots internally.
func (l *Lexer) readQuotedName() token.Token {
	tok := token.Token{Type: token.TOKEN_ILLEGAL, Literal: `"`, Pos: l.pos}
	l.readChar()
	start := l.pos
	for ; l.ch != '"' || l.peekChar() == '"'; l.readChar() {
		if l.ch == 0 {
			return tok
		}
		if l.ch == '"' {
			l.readChar()
		}
	}
	name := strings.ReplaceAll(l.input[start:l.pos], `""`, `"`)
	l.readChar()
	if name == "" || strings.ContainsAny(name, ".\x00") {
		tok.Literal = `"` + name + `"`
		return tok
	}
	return token.Token{Type: token.TOKEN_IDENT, Literal: name, Pos: tok.Pos, Quoted: true}
}

// readEscapeString reads the rest of a string such as E'a\nb', in which a
// backslash does have a special meaning.
func (l *Lexer) readEscapeString() (string, bool) {
	var sb strings.Builder
	for l.readChar(); ; l.readChar() {
		switch l.ch {
		case 0:
			return sb.String(), false
		case '\'':
			if l.peekChar() != '\'' {
				l.readChar()
				return sb.String(), utf8.ValidString(sb.String())
			}
			l.readChar()
			sb.WriteByte('\'')
		case '\\':
			l.readChar()
			switch l.ch {
			case 0:
				return sb.String(), false
			case 'n':
				sb.WriteByte('\n')
			case 't':
				sb.WriteByte('\t')
			case 'r':
				sb.WriteByte('\r')
			case 'b':
				sb.WriteByte('\b')
			case 'f':
				sb.WriteByte('\f')
			case 'x':
				l.readChar()
				if !l.readCode(&sb, 16, 1, 2) {
					return "", false
				}
			case 'u', 'U':
				digits := 4
				if l.ch == 'U' {
					digits = 8
				}
				l.readChar()
				if !l.readCode(&sb, 16, digits, digits) {
					return "", false
				}
			case '0', '1', '2', '3', '4', '5', '6', '7':
				if !l.readCode(&sb, 8, 1, 3) {
					return "", false
				}
			default:
				sb.WriteByte(l.ch)
			}
		default:
			sb.WriteByte(l.ch)
		}
	}
}

// readCode reads from least to most digits, up to the last of them, and adds the
// character that they are the code of. Four digits or more are of Unicode,
// fewer are of one byte. The code 0 is refused, as PostgreSQL does.
func (l *Lexer) readCode(sb *strings.Builder, base, least, most int) bool {
	end := l.pos
	for end < len(l.input) && end < l.pos+most {
		if _, err := strconv.ParseUint(l.input[end:end+1], base, 8); err != nil {
			break
		}
		end++
	}
	code, err := strconv.ParseUint(l.input[l.pos:end], base, 32)
	if err != nil || end-l.pos < least || code == 0 {
		return false
	}
	for l.pos < end-1 {
		l.readChar()
	}
	switch {
	case least < 4:
		sb.WriteByte(byte(code))
	case code > utf8.MaxRune || !utf8.ValidRune(rune(code)):
		return false
	default:
		sb.WriteRune(rune(code))
	}
	return true
}

func (l *Lexer) readPlaceholder() string {
	pos := l.pos
	l.readChar() // consume '$'
	for isDigit(l.ch) {
		l.readChar()
	}
	return l.input[pos:l.pos]
}

// readDollarQuote reads a dollar-quoted string $$content$$ and returns just the content.
func (l *Lexer) readDollarQuote() string {
	l.readChar() // consume first $
	l.readChar() // consume second $
	pos := l.pos
	// Read until we find closing $$ or EOF
	for l.ch != 0 && (l.ch != '$' || l.peekChar() != '$') {
		l.readChar()
	}
	content := l.input[pos:l.pos]
	if l.ch == '$' {
		l.readChar() // consume first closing $
		l.readChar() // consume second closing $
	}
	return content
}

// readString reads a string in single quotes. As in standard SQL, a quote inside
// it is written twice and a backslash has no special meaning: that is what
// PostgreSQL clients rely on to quote values safely.
func (l *Lexer) readString() (value string, closed bool) {
	l.readChar() // consume opening quote
	pos := l.pos
	for l.ch != 0 {
		if l.ch == '\'' {
			if l.peekChar() != '\'' {
				value = l.input[pos:l.pos]
				l.readChar() // consume closing quote
				return strings.ReplaceAll(value, "''", "'"), true
			}
			l.readChar() // a doubled quote stands for one
		}
		l.readChar()
	}
	return l.input[pos:l.pos], false
}

func isLetter(ch byte) bool {
	return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch == '_' || ch >= 0x80 // part of a UTF-8 character
}

func isDigit(ch byte) bool {
	return ch >= '0' && ch <= '9'
}

// Text returns the input between the positions of two tokens. The one at the end
// of the input may have any later position.
func (l *Lexer) Text(from, to int) string {
	return l.input[min(from, len(l.input)):min(max(from, to), len(l.input))]
}

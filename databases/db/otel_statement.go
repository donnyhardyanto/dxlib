package db

import (
	"regexp"
	"strings"
	"unicode"

	"github.com/donnyhardyanto/dxlib/base"
)

// dbOtelRestLeftOut ends a statement that is cut because what follows cannot
// be read without doubt.
const dbOtelRestLeftOut = "[the rest is left out]"

// dbOtelProcedureName is the name of a procedure or function after a space on
// SQL Server: words, [names] and "names" with dots between them. It does not
// take the variables of "EXEC @result = p" and "EXEC @procedure".
var dbOtelProcedureName = regexp.MustCompile(`^\s+` + dbOtelNamePart + `(?:\s*\.[\s.]*` + dbOtelNamePart + `)*`)

const dbOtelNamePart = `(?:[\p{L}_#][\p{L}\p{N}_@#$]*|\[[^\[\]]*\]|"[^"]*")`

// dbOtelStatementStarts are words that SQL Server reserves, so a text that
// starts with one of them is not a procedure call. A word that is missing here
// costs the rest of a statement in the span; it does not show a value.
var dbOtelStatementStarts = map[string]bool{
	"alter": true, "begin": true, "create": true, "declare": true, "delete": true, "drop": true,
	"exec": true, "execute": true, "if": true, "insert": true, "merge": true, "select": true,
	"set": true, "truncate": true, "update": true, "with": true,
}

// dbOtelMaskStatement returns the SQL text for a span: "?" in place of each
// text and number, and no comments. Names, keywords and placeholders stay.
//
// A word without quotes stays as a name, except where a statement takes a word
// as a value:
//   - After the name of a setting, "?" stands for all up to the next ";"
//     (dbOtelSetting).
//   - After IDENTIFIED BY the statement is cut.
//   - On SQL Server it is cut after the name of a procedure that is called, with
//     EXEC or as the first word of the text, and after the name of a procedure
//     or function that is created, whose parameters can have a word as default.
//
// The engines do not read all characters in the same way: "x" is a text on
// MariaDB, a name on PostgreSQL and Oracle, and one or the other on SQL Server
// (QUOTED_IDENTIFIER), so it is "?" there. A wrong reading would take a value
// for SQL, so the statement is cut there instead: at a quote that is not closed,
// at a backslash before a quote, at $$ and q'...' texts, at a comment inside a
// comment, at a word or number with a character such as "£" or a wide space, and,
// when the engine is not known, at each character that depends on the engine.
func dbOtelMaskStatement(dbType base.DXDatabaseType, query string) string {
	var b strings.Builder
	cutAfter := func(name string, rest string) string {
		b.WriteString(name)
		if strings.TrimSpace(rest) != "" {
			if b.Len() > 0 {
				b.WriteString(" ")
			}
			b.WriteString(dbOtelRestLeftOut)
		}
		return b.String()
	}
	setting := dbOtelSetting{isMariaDB: dbType == base.DXDatabaseTypeMariaDB}
	canBeCall := dbType == base.DXDatabaseTypeSQLServer || dbType == base.UnknownDatabaseType
	for i := 0; i < len(query); {
		written, next := dbOtelMaskNext(dbType, query, i)
		if next < 0 {
			b.WriteString(dbOtelRestLeftOut)
			break
		}
		if canBeCall && strings.Trim(written, " \t\n\v\f\r;(") != "" {
			canBeCall = false
			if !dbOtelStatementStarts[strings.ToLower(written)] {
				name := written
				if dbType == base.DXDatabaseTypeSQLServer {
					name = strings.TrimPrefix(dbOtelProcedureName.FindString(" "+query[i:]), " ")
					next = i + len(name)
				}
				return cutAfter(name, query[next:])
			}
		}
		written = setting.mask(written)
		b.WriteString(written)
		i = next
		if name, isValue := dbOtelWordValue(dbType, b.String(), written, query[i:]); isValue {
			return cutAfter(name, query[i+len(name):])
		}
	}
	return b.String()
}

// dbOtelSetting finds the settings of a statement: "SET x = word", "SET x TO
// word", "SET ROLE word", "ALTER ROLE r SET x = word". The value can be a word,
// so each SET is one, except the SET of UPDATE and, on MariaDB, of INSERT, which
// has names of columns.
type dbOtelSetting struct {
	isMariaDB    bool
	isDefinition bool // the statement has ALTER or CREATE
	hasColumns   bool // the next SET has names of columns
	part         int
}

const (
	dbOtelNoSetting   = iota
	dbOtelBeforeName  // after SET
	dbOtelInName      // the name, with its dots and "@"
	dbOtelBeforeValue // after the name
	dbOtelInValue     // "?" is written
)

// mask returns what the span gets for the next part of the statement.
func (s *dbOtelSetting) mask(written string) string {
	isBlank := strings.TrimSpace(written) == ""
	switch {
	case written == ";":
		*s = dbOtelSetting{isMariaDB: s.isMariaDB}
	case s.part == dbOtelNoSetting:
		s.readWord(written)
	case s.part == dbOtelInValue:
		return ""
	case isBlank && s.part == dbOtelBeforeName:
	case isBlank:
		s.part = dbOtelBeforeValue
		return ""
	case s.part != dbOtelBeforeValue && (written == "." || written == "@" || dbOtelIsNameByte(written[0])):
		s.part = dbOtelInName
	case s.part == dbOtelBeforeName:
		s.part = dbOtelInValue
		return "?"
	default:
		s.part = dbOtelInValue
		return " ?"
	}
	return written
}

func (s *dbOtelSetting) readWord(word string) {
	switch strings.ToLower(word) {
	case "alter", "create":
		s.isDefinition, s.hasColumns = true, false
	case "update":
		s.hasColumns = !s.isDefinition
	case "insert":
		s.hasColumns = s.isMariaDB && !s.isDefinition
	case "set":
		if !s.hasColumns {
			s.part = dbOtelBeforeName
		}
		s.hasColumns = false
	}
}

// dbOtelWordValue tells if what follows word can have a value that is written
// as a name: the arguments of EXEC and the parameters of a new procedure or
// function on SQL Server, and the password after IDENTIFIED BY, which Oracle
// also takes in double quotes. masked is the statement up to word, word included,
// and rest is the text after it. The name is the part of rest that is safe: the
// name of the procedure or function.
func dbOtelWordValue(dbType base.DXDatabaseType, masked string, word string, rest string) (string, bool) {
	switch strings.ToLower(word) {
	case "exec", "execute", "proc", "procedure", "function":
		switch dbType {
		case base.DXDatabaseTypeSQLServer:
			return dbOtelProcedureName.FindString(rest), true
		case base.UnknownDatabaseType:
			return "", true
		}
	case "by":
		const identified = "identified"
		before := strings.TrimSpace(masked[:len(masked)-len(word)])
		start := len(before) - len(identified)
		return "", start >= 0 && strings.EqualFold(before[start:], identified)
	}
	return "", false
}

// dbOtelMaskNext reads one part of q at i: what the span gets for it, and
// where the next part starts, or -1 to leave out the rest.
func dbOtelMaskNext(dbType base.DXDatabaseType, q string, i int) (string, int) {
	isMariaDB := dbType == base.DXDatabaseTypeMariaDB
	isOracle := dbType == base.DXDatabaseTypeOracle
	isSQLServer := dbType == base.DXDatabaseTypeSQLServer
	isPostgreSQL := dbType == base.DXDatabaseTypePostgreSQL || dbType == base.DXDatabaseTypePostgresSQLV2
	isKnown := isMariaDB || isOracle || isSQLServer || isPostgreSQL

	c, after := q[i], byte(0)
	if i+1 < len(q) {
		after = q[i+1]
	}
	switch {
	case c == '\'':
		return "?", dbOtelTextEnd(q, i)
	case c == '"' && (isMariaDB || isSQLServer || !isKnown):
		return "?", dbOtelTextEnd(q, i)
	case c == '"', c == '`' && isMariaDB:
		return dbOtelName(q, i, c)
	case c == '[' && isSQLServer:
		return dbOtelName(q, i, ']')
	case c == '-' && after == '-':
		// MariaDB reads "--" as a comment only before a space.
		if (isMariaDB || !isKnown) && i+2 < len(q) && !dbOtelIsSpace(q[i+2]) {
			return "", -1
		}
		return "", dbOtelLineEnd(q, i)
	case c == '#' && isMariaDB:
		return "", dbOtelLineEnd(q, i)
	case c == '/' && after == '*':
		return " ", dbOtelCommentEnd(q, i)
	case c == '$' && isPostgreSQL && dbOtelIsDigit(after), c == ':' && isOracle && dbOtelIsDigit(after):
		// The placeholders $1 and :1.
		end := i + 1
		for end < len(q) && dbOtelIsDigit(q[end]) {
			end++
		}
		return q[i:end], end
	case c == '$' && !isSQLServer:
		return "", -1
	case strings.IndexByte("`[#", c) >= 0 && !isKnown:
		return "", -1
	case dbOtelIsDigit(c), c == '.' && dbOtelIsDigit(after):
		end := dbOtelNumberEnd(q, i)
		if end >= 0 && !dbOtelIsPlainWord(q[i:end]) {
			return "", -1
		}
		return "?", end
	case dbOtelIsNameByte(c):
		end := i + 1
		for end < len(q) && (dbOtelIsNameByte(q[end]) || dbOtelIsDigit(q[end]) || q[end] == '$') {
			end++
		}
		word := q[i:end]
		if !dbOtelIsPlainWord(word) {
			return "", -1
		}
		if end < len(q) && q[end] == '\'' && (strings.EqualFold(word, "q") || strings.EqualFold(word, "nq")) {
			return "", -1
		}
		return word, end
	default:
		return q[i : i+1], i + 1
	}
}

func dbOtelIsSpace(c byte) bool { return c == ' ' || (c >= '\t' && c <= '\r') }
func dbOtelIsDigit(c byte) bool { return c >= '0' && c <= '9' }
func dbOtelIsNameByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c >= 0x80
}

// dbOtelIsPlainWord tells if each character of word above ASCII is a letter, a
// mark or a digit. Another one can be a sign of money, which starts a number on
// SQL Server, or a space, which ends the word. A byte that is not UTF-8 is not
// plain either.
func dbOtelIsPlainWord(word string) bool {
	return strings.IndexFunc(word, func(r rune) bool {
		return r >= 0x80 && !unicode.In(r, unicode.L, unicode.M, unicode.N)
	}) < 0
}

// dbOtelTextEnd is the end of the text whose quote is at i; a doubled quote is
// a part of it. A backslash before a quote ends the text on one engine and not
// on another, or by a setting of the server, so it gives -1.
func dbOtelTextEnd(q string, i int) int {
	quote := q[i]
	for i++; i < len(q); i++ {
		if q[i] != quote {
			continue
		}
		if q[i-1] == '\\' {
			return -1
		}
		if i+1 == len(q) || q[i+1] != quote {
			return i + 1
		}
		i++
	}
	return -1
}

// dbOtelName is the quoted name at i, which ends with closing.
func dbOtelName(q string, i int, closing byte) (string, int) {
	for end := i + 1; end < len(q); end++ {
		if q[end] != closing {
			continue
		}
		if end+1 == len(q) || q[end+1] != closing {
			return q[i : end+1], end + 1
		}
		end++
	}
	return "", -1
}

// dbOtelLineEnd is the end of the comment at i that ends with its line.
// PostgreSQL also ends it at a carriage return, so one that is not a part of
// "\r\n" gives -1.
func dbOtelLineEnd(q string, i int) int {
	end := len(q)
	if n := strings.IndexByte(q[i:], '\n'); n >= 0 {
		end = i + n
	}
	comment := q[i:end]
	if end < len(q) {
		comment = strings.TrimSuffix(comment, "\r")
	}
	if strings.IndexByte(comment, '\r') >= 0 {
		return -1
	}
	return end
}

// dbOtelCommentEnd is the end of the comment at i. MariaDB runs a comment that
// starts with /*! or /*M!, and some engines read a comment inside a comment, so
// these give -1. The "*" of the first "*/" can open that inner comment: "/*/".
func dbOtelCommentEnd(q string, i int) int {
	body := q[i+2:]
	n := strings.Index(body, "*/")
	if n < 0 || strings.Contains(body[:n+1], "/*") || strings.HasPrefix(body, "!") || strings.HasPrefix(body, "M!") {
		return -1
	}
	return i + 2 + n + 2
}

// dbOtelNumberEnd is the end of the number at i: 12, 1.5, 1e-5, 0xFF. An
// exponent with a sign and no digit gives -1: in "1e--" a comment can start.
func dbOtelNumberEnd(q string, i int) int {
	start := i
	isHex := q[i] == '0' && i+1 < len(q) && (q[i+1] == 'x' || q[i+1] == 'X')
	for i < len(q) {
		c := q[i]
		isExponentSign := (c == '-' || c == '+') && i > start && (q[i-1] == 'e' || q[i-1] == 'E') && !isHex
		if !dbOtelIsDigit(c) && !dbOtelIsNameByte(c) && c != '.' && !isExponentSign {
			break
		}
		if isExponentSign && (i+1 == len(q) || !dbOtelIsDigit(q[i+1])) {
			return -1
		}
		i++
	}
	return i
}

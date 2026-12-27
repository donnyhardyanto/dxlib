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

// dbOtelProcedureName is a procedure name after EXEC on SQL Server: words,
// [names] and "names" with dots between them. It does not take the variables of
// "EXEC @result = p" and "EXEC @procedure".
var dbOtelProcedureName = regexp.MustCompile(`^\s+` + dbOtelNamePart + `(?:\s*\.[\s.]*` + dbOtelNamePart + `)*`)

const dbOtelNamePart = `(?:[\p{L}_#][\p{L}\p{N}_@#$]*|\[[^\[\]]*\]|"[^"]*")`

// dbOtelMaskStatement returns the SQL text for a span: "?" in place of each
// text and number, and no comments. Names, keywords and placeholders stay.
//
// A word without quotes stays as a name, but some statements take a word as a
// value. The statement is cut before the arguments of EXEC on SQL Server and
// after IDENTIFIED BY (dbOtelWordValue). These forms are not masked: a word that
// is an argument of a procedure call without EXEC on SQL Server ("p word"), a
// word that is the value of a setting ("SET x = word"), and a text in double
// quotes on SQL Server with QUOTED_IDENTIFIER OFF. Give such a value in single
// quotes or, where the engine takes one, as a placeholder.
//
// The engines do not read all characters in the same way ("x" is a text on
// MariaDB and a name on the others). A wrong reading would take a value for
// SQL, so the statement is cut there instead: at a quote that is not closed, at
// a backslash before a quote, at $$ and q'...' texts, at a comment inside a
// comment, at a word or number with a character such as "£" or a wide space, and,
// when the engine is not known, at each character that depends on the engine.
func dbOtelMaskStatement(dbType base.DXDatabaseType, query string) string {
	var b strings.Builder
	for i := 0; i < len(query); {
		written, next := dbOtelMaskNext(dbType, query, i)
		if next < 0 {
			b.WriteString(dbOtelRestLeftOut)
			break
		}
		b.WriteString(written)
		i = next
		if name, isValue := dbOtelWordValue(dbType, b.String(), written, query[i:]); isValue {
			b.WriteString(name)
			if strings.TrimSpace(query[i+len(name):]) != "" {
				b.WriteString(" " + dbOtelRestLeftOut)
			}
			break
		}
	}
	return b.String()
}

// dbOtelWordValue tells if what follows word can have a value that is written
// as a name: the arguments of EXEC on SQL Server, and the password after
// IDENTIFIED BY, which Oracle also takes in double quotes. masked is the
// statement up to word, word included, and rest is the text after it. The name
// is the part of rest that is safe: the procedure name.
func dbOtelWordValue(dbType base.DXDatabaseType, masked string, word string, rest string) (string, bool) {
	switch {
	case strings.EqualFold(word, "exec"), strings.EqualFold(word, "execute"):
		switch dbType {
		case base.DXDatabaseTypeSQLServer:
			return dbOtelProcedureName.FindString(rest), true
		case base.UnknownDatabaseType:
			return "", true
		}
	case strings.EqualFold(word, "by"):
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
	case c == '"' && (isMariaDB || !isKnown):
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

package sqlfile

import (
	"database/sql"
	"os"
	"strings"

	"github.com/donnyhardyanto/dxlib/errors"
)

// SqlFile represents a queries holder
type SqlFile struct {
	files   []string
	queries []string
}

type sqlTokenizer struct {
	inSingleQuote  bool
	inDoubleQuote  bool
	inDollarQuote  bool
	inFunction     bool
	parenCount     int
	dollarQuoteTag string
	currentStmt    strings.Builder
	statements     []string
}

func newSQLTokenizer() *sqlTokenizer {
	return &sqlTokenizer{
		statements: make([]string, 0),
	}
}

// addChar copies one byte of the script. The script is walked byte by byte,
// and every byte that is part of a multi-byte UTF-8 character is copied as it
// is, so the character comes out whole.
func (st *sqlTokenizer) addChar(ch byte) {
	st.currentStmt.WriteByte(ch)
}

func (st *sqlTokenizer) endStatement() {
	stmt := strings.TrimSpace(st.currentStmt.String())
	if stmt != "" {
		if !strings.HasSuffix(stmt, ";") {
			stmt += ";"
		}
		st.statements = append(st.statements, stmt)
	}
	st.currentStmt.Reset()
}

// New create new SqlFile object
func New() *SqlFile {
	return &SqlFile{
		files:   make([]string, 0),
		queries: make([]string, 0),
	}
}

// File add and load queries from input file
func (s *SqlFile) File(file string) error {
	queries, err := load(file)
	if err != nil {
		return err
	}

	s.files = append(s.files, file)
	s.queries = append(s.queries, queries...)

	return nil
}

// Files add and load queries from multiple input files
func (s *SqlFile) Files(files ...string) error {
	for _, file := range files {
		if err := s.File(file); err != nil {
			return err
		}
	}
	return nil
}

// Content add and load queries from string content (for embedded SQL)
func (s *SqlFile) Content(content string) error {
	queries := loadFromContent(content)
	s.queries = append(s.queries, queries...)
	return nil
}

// loadFromContent parses SQL content from string
func loadFromContent(content string) []string {
	// Remove comments while preserving newlines
	s := removeComments(content)

	// Split into statements
	statements := splitSQLStatements(s)

	return statements
}

// Directory add and load queries from *.sql files in specified directory
func (s *SqlFile) Directory(dir string) error {
	files, err := os.ReadDir(dir)
	if err != nil {
		return err
	}

	foundSQL := false
	for _, file := range files {
		if file.IsDir() {
			continue
		}

		name := file.Name()
		if !strings.HasSuffix(name, ".sql") {
			continue
		}

		foundSQL = true
		if err := s.File(dir + "/" + name); err != nil {
			return err
		}
	}

	if !foundSQL {
		return errors.Errorf("no SQL files found in directory %s", dir)
	}

	return nil
}

// splitSQLStatements splits SQL content into individual statements
func splitSQLStatements(content string) []string {
	tokenizer := newSQLTokenizer()

	// Normalize line endings
	content = strings.ReplaceAll(content, "\r\n", "\n")

	for i := 0; i < len(content); i++ {
		ch := content[i]

		// Handle dollar quotes (PostgreSQL)
		if ch == '$' && !tokenizer.inSingleQuote && !tokenizer.inDoubleQuote {
			if !tokenizer.inDollarQuote {
				if tag := dollarQuoteTagAt(content, i); tag != "" {
					tokenizer.dollarQuoteTag = tag
					tokenizer.inDollarQuote = true
					for k := 0; k < len(tag); k++ {
						tokenizer.addChar(content[i+k])
					}
					i += len(tag) - 1
					continue
				}
			} else if strings.HasPrefix(content[i:], tokenizer.dollarQuoteTag) {
				tokenizer.inDollarQuote = false
				for k := 0; k < len(tokenizer.dollarQuoteTag); k++ {
					tokenizer.addChar(content[i+k])
				}
				i += len(tokenizer.dollarQuoteTag) - 1
				tokenizer.dollarQuoteTag = ""
				continue
			}
		}

		// Handle quotes
		if ch == 39 {
			if ch == '\'' && !tokenizer.inDoubleQuote && !tokenizer.inDollarQuote {
				if i > 0 && content[i-1] == '\'' {
					tokenizer.inSingleQuote = !tokenizer.inSingleQuote
					tokenizer.addChar(ch)
					continue
				}
				tokenizer.inSingleQuote = !tokenizer.inSingleQuote
				tokenizer.addChar(ch)
				continue
			}
		}

		if ch == '"' && !tokenizer.inSingleQuote && !tokenizer.inDollarQuote {
			if i > 0 && content[i-1] == '"' {
				tokenizer.inDoubleQuote = !tokenizer.inDoubleQuote
				tokenizer.addChar(ch)
				continue
			}
			tokenizer.inDoubleQuote = !tokenizer.inDoubleQuote
			tokenizer.addChar(ch)
			continue
		}

		// Handle parentheses and function detection
		if !tokenizer.inSingleQuote && !tokenizer.inDoubleQuote && !tokenizer.inDollarQuote {
			if ch == '(' {
				tokenizer.parenCount++
				if tokenizer.parenCount == 1 && i > 6 {
					prev := strings.ToUpper(strings.TrimSpace(content[i-6 : i]))
					if strings.HasSuffix(prev, "FUNCTION") {
						tokenizer.inFunction = true
					}
				}
			} else if ch == ')' {
				tokenizer.parenCount--
				if tokenizer.parenCount == 0 {
					tokenizer.inFunction = false
				}
			}
		}

		// Handle statement termination
		if ch == 59 {
			if ch == ';' && !tokenizer.inSingleQuote && !tokenizer.inDoubleQuote &&
				!tokenizer.inDollarQuote && tokenizer.parenCount == 0 && !tokenizer.inFunction {
				tokenizer.addChar(ch)
				tokenizer.endStatement()
				continue
			}
		}

		// Handle whitespace
		if isWhitespace(ch) {
			if !tokenizer.inSingleQuote && !tokenizer.inDoubleQuote && !tokenizer.inDollarQuote {
				if tokenizer.currentStmt.Len() > 0 && !isWhitespace(tokenizer.currentStmt.String()[tokenizer.currentStmt.Len()-1]) {
					tokenizer.addChar(' ')
				}
			} else {
				tokenizer.addChar(ch)
			}
			continue
		}

		tokenizer.addChar(ch)
	}

	// Add any remaining statement
	if tokenizer.currentStmt.Len() > 0 {
		tokenizer.endStatement()
	}

	return tokenizer.statements
}

// removeComments removes SQL comments while preserving line structure
func removeComments(content string) string {
	var result strings.Builder
	inLineComment := false
	inBlockComment := false
	// Quote state. Without it a comment marker inside a string literal was taken
	// for a comment and the rest of the value was deleted, so
	// VALUES ('range 2026-01-01 -- 2026-12-31') silently stored a truncated
	// string, and a /* in a literal ate everything up to the next */ even across
	// statement boundaries.
	inSingleQuote := false
	inDoubleQuote := false
	i := 0

	for i < len(content) {
		// Track literals before looking for comments: inside a literal, a comment
		// marker is data.
		if !inLineComment && !inBlockComment {
			if content[i] == '\'' && !inDoubleQuote {
				// SQL escapes a quote by doubling it, so '' is one character of
				// data rather than a close followed by an open.
				if inSingleQuote && i+1 < len(content) && content[i+1] == '\'' {
					result.WriteString("''")
					i += 2
					continue
				}
				inSingleQuote = !inSingleQuote
				result.WriteByte(content[i])
				i++
				continue
			}
			if content[i] == '"' && !inSingleQuote {
				inDoubleQuote = !inDoubleQuote
				result.WriteByte(content[i])
				i++
				continue
			}
		}
		inString := inSingleQuote || inDoubleQuote

		// Handle block comments /* */
		if i < len(content)-1 && content[i] == '/' && content[i+1] == '*' && !inLineComment && !inBlockComment && !inString {
			inBlockComment = true
			i += 2
			continue
		}
		if i < len(content)-1 && content[i] == '*' && content[i+1] == '/' && inBlockComment {
			inBlockComment = false
			i += 2
			continue
		}

		// Handle line comments --
		if i < len(content)-1 && content[i] == '-' && content[i+1] == '-' && !inBlockComment && !inLineComment && !inString {
			inLineComment = true
			i += 2
			continue
		}
		if inLineComment && content[i] == '\n' {
			inLineComment = false
			result.WriteByte('\n')
			i++
			continue
		}

		// Keep all non-comment characters
		if !inBlockComment && !inLineComment {
			result.WriteByte(content[i])
		}
		i++
	}

	return result.String()
}

// load reads and parses SQL file content
func load(path string) ([]string, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.Errorf("failed to read file %s: %+v", path, err)
	}

	// Remove comments while preserving newlines
	s := removeComments(string(content))

	// Split into statements
	statements := splitSQLStatements(s)

	return statements, nil
}

// Exec executes SQL statements
func (s *SqlFile) Exec(db *sql.DB) (res []sql.Result, err error) {
	if db == nil {
		return nil, errors.Errorf("nil databases connection")
	}

	tx, err := db.Begin()
	if err != nil {
		return nil, errors.Errorf("failed to begin transaction: %+v", err)
	}
	defer saveTx(tx, &err)

	var results []sql.Result
	for _, query := range s.queries {
		query = strings.TrimSpace(query)
		if query == "" || strings.HasPrefix(query, "--") {
			continue
		}

		r, err := tx.Exec(query)
		if err != nil {
			return nil, errors.Errorf("SQL error: %+v\nQuery: %s", err, query)
		}
		results = append(results, r)
	}

	return results, nil
}

// Helper functions
func isWhitespace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}

// isIdentChar reports a byte that may continue an identifier. A byte of 0x80
// or above is part of a non-ASCII character, which PostgreSQL also allows.
func isIdentChar(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') ||
		(ch >= 'A' && ch <= 'Z') ||
		(ch >= '0' && ch <= '9') ||
		ch == '_' || ch >= 0x80
}

// dollarQuoteTagAt returns the dollar-quote tag that opens at content[i], or
// "" when the '$' there opens none. PostgreSQL's tag is $$ or $name$, where
// name starts with a letter or underscore and goes on with letters, digits and
// underscores; the body may start right after the closing '$'. A '$' that
// continues an identifier (a$b) or starts a positional parameter ($1) opens
// no quote.
func dollarQuoteTagAt(content string, i int) string {
	if i > 0 && (isIdentChar(content[i-1]) || content[i-1] == '$') {
		return ""
	}
	j := i + 1
	if j < len(content) && (isIdentChar(content[j]) && !(content[j] >= '0' && content[j] <= '9')) {
		for j < len(content) && isIdentChar(content[j]) {
			j++
		}
	}
	if j < len(content) && content[j] == '$' {
		return content[i : j+1]
	}
	return ""
}

// saveTx handles transaction commit/rollback
func saveTx(tx *sql.Tx, err *error) {
	if p := recover(); p != nil {
		tx.Rollback()
		panic(p)
	} else if *err != nil {
		tx.Rollback()
	} else {
		*err = tx.Commit()
	}
}

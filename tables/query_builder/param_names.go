package query_builder

import (
	"fmt"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/utils"
)

// uniqueParamName returns name, or name_2, name_3... when args already holds it,
// so a second condition on the same field keeps its own value.
func uniqueParamName(args utils.JSON, name string) string {
	if _, taken := args[name]; !taken {
		return name
	}
	for i := 2; ; i++ {
		candidate := fmt.Sprintf("%s_%d", name, i)
		if _, taken := args[candidate]; !taken {
			return candidate
		}
	}
}

// paramBase turns a field name into a bind name: anything but a letter, a
// digit or an underscore (the dot of table.field) becomes an underscore, since
// a bind name ends at the first other character.
func paramBase(fieldName string) string {
	b := []byte(fieldName)
	for i, c := range b {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			b[i] = '_'
		}
	}
	if len(b) == 0 || (b[0] >= '0' && b[0] <= '9') {
		return "p_" + string(b)
	}
	return string(b)
}

// bindParam binds value under a name of its own derived from hint and returns
// the name.
func bindParam(args utils.JSON, hint string, value any) string {
	name := uniqueParamName(args, paramBase(hint))
	args[name] = value
	return name
}

// likeEscaper escapes the LIKE wildcards with '!', which every engine takes as
// the ESCAPE character; a backslash is matched as itself. '\' is not used: on
// MariaDB and MySQL it opens an escape inside the literal, so ESCAPE '\' is an
// unclosed string there.
var likeEscaper = strings.NewReplacer(`!`, `!!`, `%`, `!%`, `_`, `!_`)

// LikeContainsPattern returns the pattern that matches value anywhere in the
// text, escaped for the ESCAPE '!' clause the builder writes.
func LikeContainsPattern(value string) string {
	return "%" + likeEscaper.Replace(value) + "%"
}

// LikeCondition writes a case-sensitive LIKE of quotedField against the bind
// name param, with ESCAPE '!'.
func LikeCondition(quotedField, param string) string {
	return fmt.Sprintf("%s LIKE :%s ESCAPE '!'", quotedField, param)
}

// ILikeCondition writes a case-insensitive LIKE for the engine: ILIKE on
// PostgreSQL, LOWER(field) LIKE LOWER(:param) elsewhere, with ESCAPE '!'.
func ILikeCondition(dbType base.DXDatabaseType, quotedField, param string) string {
	switch dbType {
	case base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypePostgresSQLV2:
		return fmt.Sprintf("%s ILIKE :%s ESCAPE '!'", quotedField, param)
	default:
		return fmt.Sprintf("LOWER(%s) LIKE LOWER(:%s) ESCAPE '!'", quotedField, param)
	}
}

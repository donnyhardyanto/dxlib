package db

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/errors"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/sijms/go-ora/v2/network"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestDbOtelMaskStatement(t *testing.T) {
	const (
		pg        = base.DXDatabaseTypePostgreSQL
		pgV2      = base.DXDatabaseTypePostgresSQLV2
		mariaDB   = base.DXDatabaseTypeMariaDB
		oracle    = base.DXDatabaseTypeOracle
		sqlServer = base.DXDatabaseTypeSQLServer
		unknown   = base.UnknownDatabaseType
		cut       = dbOtelRestLeftOut
	)
	type engines []base.DXDatabaseType
	every := engines{pg, pgV2, mariaDB, oracle, sqlServer, unknown}
	// Most texts are parts of a statement, so each one is read after this word.
	const before = "select "
	for _, tc := range []struct {
		engines engines
		query   string
		want    string
	}{
		{every, "", ""},
		{every, "select a1, b from t2 where c = 'x' and d = 5", "select a1, b from t2 where c = ? and d = ?"},
		{every, "a = :name and b = @p1 and c = ?", "a = :name and b = @p1 and c = ?"},
		{every, "a = 'it''s' and b = ''", "a = ? and b = ?"},
		{every, "a in (1,-2.5, .5, 1e-5, 3E+7, 0xFF)", "a in (?,-?, ?, ?, ?, ?)"},
		{every, "0xE-1", "?-?"},
		{every, "0XE+1", "?+?"},
		{every, "a = N'x' or a = E'x'", "a = N? or a = E?"},
		{every, "a -- secret 'x\nand b", "a \nand b"},
		{every, "a --", "a "},
		{every, "a/* secret ' */b", "a b"},
		{every, "prénom = 'x'", "prénom = ?"},
		// A backslash that is not before a quote is a part of the text.
		{every, `a like '%\_x%' and b`, "a like ? and b"},
		// What is not closed, or can be read in two ways, ends the statement.
		{every, "a = 'secret", "a = " + cut},
		{every, `a = 'x\' or b = 'secret'`, "a = " + cut},
		{every, "a /* secret", "a " + cut},
		{every, "a /* x /* y */ 'secret' */", "a " + cut},
		// "/*/" opens a comment, also inside another one.
		{every, "select 1 /* a /*/ don't */ b */ where c = 'secret' and d = 'x'", "select ? " + cut},
		{every, "select 1 /* a /*/ secret */ b */ from t", "select ? " + cut},
		{every, "a /*/*/ secret */ b */ c", "a " + cut},
		{every, "a /*/ secret ' */ b /**/ c", "a   b   c"},
		{every, "a /*! 'secret' */", "a " + cut},
		{every, "a /*M! 'secret' */", "a " + cut},
		// PostgreSQL ends a "--" comment at a carriage return too.
		{every, "a -- b\r and c = 'x\ny' and d = 'secret'", "a " + cut},
		{every, "a -- secret\r", "a " + cut},
		{every, "a -- secret\r\nand b = 'x'", "a \nand b = ?"},
		// "1e" is a number on SQL Server, so what follows can be a comment.
		{every, "a = 1e-- it's\nand b = 'secret'", "a = " + cut},
		// A character that is not a letter can be a sign of money or a space.
		{every, "a = €12.5 and b = 5", "a = " + cut},
		{every, "a = £1234", "a = " + cut},
		{every, "exec\u00a0p secret", cut},
		{every, "a identified\u00a0by secret", "a " + cut},
		{every, "1\u00a0exec p secret", cut},
		{every, "a\xff = 1", cut},
		{every, "pre\u0301nom = 'x' and 名前 = 5", "pre\u0301nom = ? and 名前 = ?"},
		{every, "a = q'[secret]'", "a = " + cut},
		{every, "a = NQ'[secret]'", "a = " + cut},

		{engines{pg, pgV2, oracle}, `select "a""b", "c1" from "t"`, `select "a""b", "c1" from "t"`},
		{every, `select "a`, "select " + cut},
		{engines{pg, pgV2, oracle, sqlServer}, "a --secret", "a "},
		// "x" is a text on SQL Server with QUOTED_IDENTIFIER OFF.
		{engines{mariaDB, sqlServer, unknown}, `a = "secret" and b = "x""y"`, "a = ? and b = ?"},
		{engines{mariaDB, unknown}, "5--1 'secret'", "?" + cut},
		{engines{mariaDB}, "select `a``1` from `t1` # secret 'x\nwhere b", "select `a``1` from `t1` \nwhere b"},
		{engines{sqlServer}, "select [it's], [a]]1] from [t1] where m = $12.5", "select [it's], [a]]1] from [t1] where m = $?"},
		{engines{sqlServer}, "select id from #temp", "select id from #temp"},
		// A word can be a text argument of a procedure.
		{engines{sqlServer}, "exec p secret", "exec p " + cut},
		{engines{sqlServer}, "EXECUTE [dbo].\"p\" @a = secret", "EXECUTE [dbo].\"p\" " + cut},
		{engines{sqlServer}, "exec db1 . . p1 [secret]", "exec db1 . . p1 " + cut},
		{engines{sqlServer}, "exec p'secret'", "exec p " + cut},
		{engines{sqlServer}, "exec p;1 secret", "exec p " + cut},
		{engines{sqlServer}, "exec @result = p secret", "exec " + cut},
		{engines{sqlServer}, "exec /* a */ p secret", "exec " + cut},
		{engines{sqlServer}, "exec('secret')", "exec " + cut},
		{engines{sqlServer}, "exec [secret", "exec " + cut},
		{engines{sqlServer}, "exec dbo.p ", "exec dbo.p"},
		{engines{sqlServer}, "select [exec], executed from t", "select [exec], executed from t"},
		{engines{unknown}, "exec p secret", "exec " + cut},
		{engines{pg, pgV2, mariaDB, oracle}, "execute p", "execute p"},
		// A password is a word, or a name in double quotes, on Oracle.
		{every, "create user u identified by secret", "create user u identified by " + cut},
		{every, "ALTER USER u IDENTIFIED\n/* a */ BY \"secret\" ACCOUNT UNLOCK", "ALTER USER u IDENTIFIED\n  BY " + cut},
		{every, "select identified from t order by a", "select identified from t order by a"},

		{engines{pg, pgV2}, "a = $12 and b = any(array[1,2]) and c #> d", "a = $12 and b = any(array[?,?]) and c #> d"},
		{engines{pg, pgV2}, "a = $$secret$$", "a = " + cut},
		{engines{pg, pgV2}, "a = $tag$secret$tag$", "a = " + cut},
		{engines{pg, pgV2}, "a[1:2]", "a[?:?]"},
		{engines{oracle}, "select a from v$session where b = :1", "select a from v$session where b = :1"},
		{engines{unknown}, "a = $1", "a = " + cut},
		{engines{unknown}, "a [secret]", "a " + cut},
		{engines{unknown}, "a `secret`", "a " + cut},
		{engines{unknown}, "a # secret", "a " + cut},
	} {
		for _, engine := range tc.engines {
			if got := dbOtelMaskStatement(engine, before+tc.query); got != before+tc.want {
				t.Errorf("%v: %q gives %q, want %q", engine, before+tc.query, got, before+tc.want)
			}
		}
	}
}

// The first word of a text, and SET, decide if a word without quotes is a value.
func TestDbOtelMaskStatementFromItsFirstWord(t *testing.T) {
	const (
		pg        = base.DXDatabaseTypePostgreSQL
		pgV2      = base.DXDatabaseTypePostgresSQLV2
		mariaDB   = base.DXDatabaseTypeMariaDB
		oracle    = base.DXDatabaseTypeOracle
		sqlServer = base.DXDatabaseTypeSQLServer
		unknown   = base.UnknownDatabaseType
		cut       = dbOtelRestLeftOut
	)
	type engines []base.DXDatabaseType
	every := engines{pg, pgV2, mariaDB, oracle, sqlServer, unknown}
	for _, tc := range []struct {
		engines engines
		query   string
		want    string
	}{
		// The value of a setting can be a word, with "=", with TO or with neither.
		{every, "SET app.user_email = secret", "SET app.user_email ?"},
		{every, "set app.user_email=secret", "set app.user_email ?"},
		{every, "SET app.user_email TO secret, secret", "SET app.user_email ?"},
		{every, "SET LOCAL app.user_email = secret", "SET LOCAL ?"},
		{every, "SET ROLE secret", "SET ROLE ?"},
		{every, "SET SESSION AUTHORIZATION secret", "SET SESSION ?"},
		{every, "SET/* a */app.x -- b\n= secret", "SET app.x ?"},
		{every, "SET 'secret' = secret", "SET ?"},
		{every, "SET @a = :value", "SET @a ?"},
		{every, "SET @a := secret; select b from t", "SET @a ?; select b from t"},
		{every, "SET NOCOUNT ON; select b from t where c = 'x'", "SET NOCOUNT ?; select b from t where c = ?"},
		{every, "SET x = 'a;b' + secret; select b", "SET x ?; select b"},
		{every, "SET x = 'secret", "SET x ?" + cut},
		{every, "SET x", "SET x"},
		{every, "SET x ;", "SET x;"},
		{every, "select 1; set x = secret", "select ?; set x ?"},
		{every, "update t set a = 1; set x = secret", "update t set a = ?; set x ?"},
		{every, "update t set a = 1 set x = secret", "update t set a = ? set x ?"},
		{every, "ALTER ROLE u SET x = secret", "ALTER ROLE u SET x ?"},
		{every, "ALTER ROLE update SET x = secret", "ALTER ROLE update SET x ?"},
		{every, "ALTER SESSION SET x = secret y = secret", "ALTER SESSION SET x ?"},
		{engines{pg, pgV2, mariaDB, oracle}, "create or replace function update() returns int set x = secret", "create or replace function update() returns int set x ?"},
		// The SET of a changed row has names of columns.
		{every, "update t set a = b, c = 'x' where d = 5", "update t set a = b, c = ? where d = ?"},
		{every, "insert into t (a) values (1) on conflict (a) do update set a = b", "insert into t (a) values (?) on conflict (a) do update set a = b"},
		{every, "merge into t using s on (a = b) when matched then update set c = d when not matched then insert (c) values (d)", "merge into t using s on (a = b) when matched then update set c = d when not matched then insert (c) values (d)"},
		{engines{mariaDB}, "insert into t set a = b", "insert into t set a = b"},
		{engines{pg, pgV2, oracle, sqlServer, unknown}, "insert into t set a = b", "insert into t set a ?"},

		// SQL Server calls a procedure without EXEC at the start of a text.
		{engines{sqlServer}, "p secret", "p " + cut},
		{engines{sqlServer}, " -- a\n /* b */ ;p secret", " \n   ;p " + cut},
		{engines{sqlServer}, "[dbo].[p] secret", "[dbo].[p] " + cut},
		{engines{sqlServer}, `"p" secret`, `"p" ` + cut},
		{engines{sqlServer}, "db1..p1 @a = secret", "db1..p1 " + cut},
		{engines{sqlServer}, "p\u00a0secret", cut},
		{engines{sqlServer}, "{call p(secret)}", cut},
		{engines{sqlServer}, "p", "p"},
		{engines{unknown}, "p secret", "p " + cut},
		{engines{unknown}, `"secret" secret`, "? " + cut},
		{engines{sqlServer, unknown}, "commit", "commit"},
		{engines{sqlServer, unknown}, ";with a as (select 1) select b from a", ";with a as (select ?) select b from a"},
		{engines{sqlServer, unknown}, "(select a from t)", "(select a from t)"},
		{engines{sqlServer}, "exec p secret", "exec p " + cut},
		{every, "create table t (a int)", "create table t (a int)"},
		// The default of a parameter can be a word on SQL Server.
		{engines{sqlServer}, "create procedure dbo.p @a varchar(9) = secret as select 1", "create procedure dbo.p " + cut},
		{engines{sqlServer}, "alter proc p @a varchar(9) = secret as select 1", "alter proc p " + cut},
		{engines{sqlServer}, "create function f(@a varchar(9) = secret) returns int", "create function f " + cut},
		{engines{sqlServer}, "drop procedure p", "drop procedure p"},
		{engines{unknown}, "create procedure p @a varchar(9) = secret as select 1", "create procedure " + cut},
	} {
		for _, engine := range tc.engines {
			if got := dbOtelMaskStatement(engine, tc.query); got != tc.want {
				t.Errorf("%v: %q gives %q, want %q", engine, tc.query, got, tc.want)
			}
		}
	}
}

// A masked or left out table gives no name, and no part of the text that takes
// its place.
func TestTheTableNameOfAMaskedStatement(t *testing.T) {
	for _, tc := range []struct {
		engine base.DXDatabaseType
		query  string
		want   string
	}{
		{base.DXDatabaseTypePostgreSQL, `select id from "users"`, "users"},
		{base.DXDatabaseTypePostgreSQL, `select id from "app"."users"`, "app.users"},
		{base.DXDatabaseTypePostgreSQL, "select id from users where a = 'x", "users"},
		{base.DXDatabaseTypePostgreSQL, "select id from $$secret$$", ""},
		{base.UnknownDatabaseType, `select id from "users"`, ""},
		{base.UnknownDatabaseType, "select id from `users`", ""},
		{base.UnknownDatabaseType, "select id from users where a = $1", "users"},
	} {
		if got := dbOtelParseTableName(dbOtelMaskStatement(tc.engine, tc.query)); got != tc.want {
			t.Errorf("%v: %q gives the table %q, want %q", tc.engine, tc.query, got, tc.want)
		}
	}
}

// No part of a long value may get into the span when a long statement is cut,
// and DbOtelStart gives the frame of its caller.
func TestDbOtelStartOfALongStatement(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	savedTP, savedEnabled := otel.GetTracerProvider(), core.IsOtelEnabled
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	core.IsOtelEnabled = true
	defer func() {
		otel.SetTracerProvider(savedTP)
		core.IsOtelEnabled = savedEnabled
	}()
	if dxlibOtel.DBQueryDuration == nil {
		if err := dxlibOtel.InitMetrics(); err != nil {
			t.Fatal(err)
		}
	}
	query := "insert into notes (body) values ('" + strings.Repeat("secret ", dbOtelMaxStatementLen) + "') " + strings.Repeat("x", dbOtelMaxStatementLen)
	_, end := DbOtelStart(context.Background(), "db.EXEC", query, 2)
	end(nil, 1)
	attributes := map[string]string{}
	for _, a := range rec.Ended()[0].Attributes() {
		attributes[string(a.Key)] = a.Value.Emit()
	}
	statement := attributes["db.statement"]
	if !strings.HasPrefix(statement, "insert into notes (body) values (?) xxx") || strings.Contains(statement, "secret") || len(statement) != dbOtelMaxStatementLen+len("...") {
		t.Errorf("db.statement has %d bytes: %.80q", len(statement), statement)
	}
	if got := attributes["code.function"]; got != "TestDbOtelStartOfALongStatement" {
		t.Errorf("code.function %q, want the caller of DbOtelStart", got)
	}
}

type secretError struct{}

func (secretError) Error() string { return "secret" }

func TestDbOtelErrorReason(t *testing.T) {
	const leftOut = " (its text is left out, it can hold a value)"
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&pgconn.PgError{Code: "23505", Message: "secret"}, "PostgreSQL error, SQLSTATE 23505" + leftOut},
		// A code that has not the form of an SQLSTATE is left out.
		{&pgconn.PgError{Code: "secret", Message: "secret"}, "PostgreSQL error" + leftOut},
		{&pgconn.PgError{Code: "secre", Message: "secret"}, "PostgreSQL error" + leftOut},
		{&mysql.MySQLError{Number: 1062, Message: "secret"}, "MariaDB error 1062" + leftOut},
		{&mysql.MySQLError{Number: 1062, SQLState: [5]byte{'2', '3', '0', '0', '0'}, Message: "secret"}, "MariaDB error 1062, SQLSTATE 23000" + leftOut},
		{mssql.Error{Number: 2627, Message: "secret"}, "SQL Server error 2627" + leftOut},
		{&network.OracleError{ErrCode: 942, ErrMsg: "secret"}, "Oracle error ORA-00942" + leftOut},
		{mysql.ErrInvalidConn, "MariaDB: invalid connection"},
		{errors.New(dbOtelDatabaseClosed), "sql: database is closed"},
		{io.ErrUnexpectedEOF, "unexpected EOF"},
		{secretError{}, "error of type db.secretError; its text is left out, it can hold a value"},
	} {
		for _, err := range []error{tc.err, errors.Wrap(tc.err, "DB_EXEC_ERROR sql=secret")} {
			if got := dbOtelErrorReason(err); got != tc.want {
				t.Errorf("%v gives %q, want %q", err, got, tc.want)
			}
		}
	}
}

//go:build integration

package databases

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/jmoiron/sqlx"
	_ "github.com/microsoft/go-mssqldb"
)

// TestSQLServerDecryptExpressionsReadBackTheText encrypts a text with a
// non-ASCII character through encryptExpr on a live SQL Server and reads it
// back through both decrypt expressions: decryptExpr (this package) and
// db.DecryptExpression. go-mssqldb sends a Go string as NVARCHAR, so the
// encrypted bytes are UTF-16; each expression must return the text as it was
// written (BUG-147). The key expression casts SESSION_CONTEXT, a sql_variant,
// to NVARCHAR(MAX): ENCRYPTBYPASSPHRASE refuses a sql_variant passphrase
// (BUG-148), and CONCAT refuses one too (error 257), so a salted hash read
// its salt through the same cast; it must give the bytes the models package
// writes, which binds its salt as an NVARCHAR.
//
// It runs when DXLIB_MODELS_IT_SQLSERVER_DSN is set, as
// databases/models/testdata/integration/run.sh sets it.
func TestSQLServerDecryptExpressionsReadBackTheText(t *testing.T) {
	dsn := os.Getenv("DXLIB_MODELS_IT_SQLSERVER_DSN")
	if dsn == "" {
		t.Skip("DXLIB_MODELS_IT_SQLSERVER_DSN not set")
	}
	sqlDB, err := sql.Open("sqlserver", dsn)
	if err != nil {
		t.Fatalf("sql.Open(sqlserver): %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	// SQL Server refuses logins (error 18456) while it upgrades msdb on
	// first start: wait up to five minutes, as the models tests do.
	deadline := time.Now().Add(5 * time.Minute)
	for {
		if err = sqlDB.Ping(); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("SQL Server: no answer within 5 minutes: %v", err)
		}
		time.Sleep(2 * time.Second)
	}

	// SESSION_CONTEXT and a #temp table belong to one session: hold one
	// connection for every statement (go-mssqldb resets a pooled one).
	ctx := context.Background()
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	const (
		sessionKey = "app.encryption_key"
		key        = "test key one"
		text       = "Adà Lovelace, Zürich ü"
	)
	dbType := base.DXDatabaseTypeSQLServer

	if _, err := conn.ExecContext(ctx, "EXEC sp_set_session_context @key = @p1, @value = @p2", sessionKey, key); err != nil {
		t.Fatalf("sp_set_session_context: %v", err)
	}
	if _, err := conn.ExecContext(ctx, "CREATE TABLE #bug147 (id INT PRIMARY KEY, name_encrypted VARBINARY(MAX))"); err != nil {
		t.Fatalf("CREATE TABLE #bug147: %v", err)
	}
	insert := fmt.Sprintf("INSERT INTO #bug147 (id, name_encrypted) VALUES (1, %s)", encryptExpr(dbType, 1, sessionKey))
	if _, err := conn.ExecContext(ctx, insert, text); err != nil {
		t.Fatalf("%s: %v", insert, err)
	}

	t.Run("salted hash matches the models form", func(t *testing.T) {
		models := "HASHBYTES('SHA2_256', CONCAT(CAST(@p2 AS NVARCHAR(MAX)), @p1))"
		q := fmt.Sprintf("SELECT %s, %s", hashExpr(dbType, 1, sessionKey), models)
		var got, want []byte
		if err := conn.QueryRowContext(ctx, q, text, key).Scan(&got, &want); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if len(want) == 0 || string(got) != string(want) {
			t.Errorf("%s:\n hashExpr    %x\n models form %x", q, got, want)
		}
	})

	for _, c := range []struct {
		name string
		expr string
	}{
		{"databases.decryptExpr", decryptExpr(dbType, "name_encrypted", sessionKey)},
		{"db.DecryptExpression", db.DecryptExpression(dbType, "name_encrypted", sessionKey)},
	} {
		t.Run(c.name, func(t *testing.T) {
			q := fmt.Sprintf("SELECT %s FROM #bug147 WHERE id = 1", c.expr)
			var got sql.NullString
			if err := conn.QueryRowContext(ctx, q).Scan(&got); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			if !got.Valid {
				t.Fatalf("%s: got NULL, want %q", q, text)
			}
			if got.String != text {
				t.Errorf("%s:\n got  %q\n want %q", q, got.String, text)
			}
		})
	}
}

// TestSQLServerEncryptedSelectLimitOnLive runs the limit forms of the
// encrypted select on a live SQL Server (BUG-155): T-SQL has no LIMIT, so the
// select writes OFFSET/FETCH, after "order by (select null)" when the caller
// gives no order. The table lives in the test's transaction and goes with
// its rollback.
//
// It runs when DXLIB_MODELS_IT_SQLSERVER_DSN is set, as
// databases/models/testdata/integration/run.sh sets it.
func TestSQLServerEncryptedSelectLimitOnLive(t *testing.T) {
	dsn := os.Getenv("DXLIB_MODELS_IT_SQLSERVER_DSN")
	if dsn == "" {
		t.Skip("DXLIB_MODELS_IT_SQLSERVER_DSN not set")
	}
	sqlDB, err := sqlx.Open("sqlserver", dsn)
	if err != nil {
		t.Fatalf("sqlx.Open(sqlserver): %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	deadline := time.Now().Add(5 * time.Minute)
	for {
		if err = sqlDB.Ping(); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("SQL Server: no answer within 5 minutes: %v", err)
		}
		time.Sleep(2 * time.Second)
	}
	tx, err := sqlDB.Beginx()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })

	const table = "dxlib_it_bug155"
	for _, s := range []string{
		"CREATE TABLE " + table + " (id INT PRIMARY KEY, name NVARCHAR(50))",
		"INSERT INTO " + table + " (id, name) VALUES (1, N'one'), (2, N'two'), (3, N'three')",
	} {
		if _, err := tx.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	dtx := &DXDatabaseTx{Tx: tx, Database: &DXDatabase{DatabaseType: base.DXDatabaseTypeSQLServer}, Ctx: context.Background()}
	cols := []string{"id", "name"}

	limit, order := 2, "id DESC"
	rows, err := dtx.SelectWithEncryption(table, cols, nil, nil, &order, &limit)
	if err != nil {
		t.Fatalf("SelectWithEncryption(id DESC, limit 2): %v", err)
	}
	if len(rows) != 2 || fmt.Sprint(rows[0]["id"]) != "3" || fmt.Sprint(rows[1]["id"]) != "2" {
		t.Errorf("SelectWithEncryption(id DESC, limit 2) = %v; want rows 3 and 2", rows)
	}

	rows, err = dtx.SelectWithEncryption(table, cols, nil, nil, nil, &limit)
	if err != nil {
		t.Fatalf("SelectWithEncryption(limit 2, no order): %v", err)
	}
	if len(rows) != 2 {
		t.Errorf("SelectWithEncryption(limit 2, no order) = %v; want 2 rows", rows)
	}

	one, err := dtx.SelectOneWithEncryption(table, cols, nil, utils.JSON{"id": 2})
	if err != nil {
		t.Fatalf("SelectOneWithEncryption: %v", err)
	}
	if fmt.Sprint(one["name"]) != "two" {
		t.Errorf("SelectOneWithEncryption(id 2) = %v; want name two", one)
	}
}

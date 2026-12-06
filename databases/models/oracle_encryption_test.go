package models

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// oracleFormatMarker is the first five bytes of a value DXLIB_CRYPTO wrote.
var oracleFormatMarker = []byte{0xFF, 'D', 'X', 'E', '1'}

func oracleDeriveForTest(passphrase, label string) []byte {
	m := hmac.New(sha256.New, []byte(passphrase))
	m.Write([]byte(label))
	return m.Sum(nil)
}

// oracleSealForTest writes value in the DXLIB_CRYPTO format v1 with iv, as
// the package does; the live test checks the package against
// oracleOpenForTest, so both sides pin the same format.
func oracleSealForTest(value, passphrase string, iv []byte) []byte {
	block, _ := aes.NewCipher(oracleDeriveForTest(passphrase, "dxlib-oracle-enc-v1"))
	plain := []byte(value)
	pad := aes.BlockSize - len(plain)%aes.BlockSize
	plain = append(plain, bytes.Repeat([]byte{byte(pad)}, pad)...)
	ct := make([]byte, len(plain))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(ct, plain)
	body := append(append(append([]byte{}, oracleFormatMarker...), iv...), ct...)
	m := hmac.New(sha256.New, oracleDeriveForTest(passphrase, "dxlib-oracle-mac-v1"))
	m.Write(body)
	return m.Sum(body)
}

// oracleOpenForTest reads a value in the DXLIB_CRYPTO format v1.
func oracleOpenForTest(data []byte, passphrase string) (string, error) {
	n := len(data)
	if n < 69 || (n-21-32)%16 != 0 || !bytes.Equal(data[:5], oracleFormatMarker) {
		return "", errors.New("not in the format")
	}
	m := hmac.New(sha256.New, oracleDeriveForTest(passphrase, "dxlib-oracle-mac-v1"))
	m.Write(data[:n-32])
	if !hmac.Equal(m.Sum(nil), data[n-32:]) {
		return "", errors.New("the tag does not verify")
	}
	block, _ := aes.NewCipher(oracleDeriveForTest(passphrase, "dxlib-oracle-enc-v1"))
	ct := data[21 : n-32]
	plain := make([]byte, len(ct))
	cipher.NewCBCDecrypter(block, data[5:21]).CryptBlocks(plain, ct)
	pad := int(plain[len(plain)-1])
	if pad < 1 || pad > aes.BlockSize {
		return "", errors.New("bad padding")
	}
	return string(plain[:len(plain)-pad]), nil
}

func TestOracleFormatRoundTripAndWrongKey(t *testing.T) {
	iv := bytes.Repeat([]byte{7}, 16)
	for _, v := range []string{"a", "Ada Lovelace 1815", strings.Repeat("é", 40), strings.Repeat("x", 16)} {
		sealed := oracleSealForTest(v, "k1", iv)
		if got, err := oracleOpenForTest(sealed, "k1"); err != nil || got != v {
			t.Errorf("open(seal(%q)) = %q, %v", v, got, err)
		}
		if _, err := oracleOpenForTest(sealed, "k2"); err == nil {
			t.Errorf("open(seal(%q)) with another key: no error", v)
		}
	}
}

// The marker's first byte, 0xFF, is a byte UTF-8 never holds: a plain value
// written in AL32UTF8 never starts with the marker. (In a single-byte
// character set it may; the one-time step also checks the length and the
// HMAC tag, and the rehash compares the whole five-byte marker.)
func TestOracleFormatMarkerNeverStartsUTF8(t *testing.T) {
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		var b [utf8.UTFMax]byte
		n := utf8.EncodeRune(b[:], r)
		if bytes.IndexByte(b[:n], 0xFF) >= 0 {
			t.Fatalf("rune %U encodes to % x, which holds 0xFF", r, b[:n])
		}
	}
}

// BUG-144: on Oracle the model encrypts through DXLIB_CRYPTO.ENCRYPT, with
// the value bound before the key (Oracle binds by position), and the views
// decrypt through DXLIB_CRYPTO.DECRYPT with the key read from the session's
// context, with its full length.
func TestModelOracleEncryptsThroughThePackage(t *testing.T) {
	const keyValue = "oracle-raw-key"
	table := customersTable(ModelDBKeySourceRaw, keyValue, ModelDBKeySourceRaw, "oracle-raw-salt")
	_, values, args, err := table.buildInsertData(base.DXDatabaseTypeOracle, utils.JSON{"id": int64(1), "name": "Ada"})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if !strings.Contains(values, "DXLIB_CRYPTO.ENCRYPT(:p2, :p3)") || strings.Contains(values, "CAST_TO_RAW(:p2)") {
		t.Errorf("insert VALUES = %q; want DXLIB_CRYPTO.ENCRYPT(:p2, :p3), the value then the key", values)
	}
	if len(args) < 3 || args[1] != "Ada" || args[2] != keyValue {
		t.Errorf("insert args = %v; want the value then the key at :p2 and :p3", args)
	}
	set, _, err := table.buildUpdateData(base.DXDatabaseTypeOracle, utils.JSON{"name": "Ada"})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if !strings.Contains(set, "name_encrypted = DXLIB_CRYPTO.ENCRYPT(:p1, :p2)") {
		t.Errorf("update SET = %q; want name_encrypted = DXLIB_CRYPTO.ENCRYPT(:p1, :p2)", set)
	}

	view := NewModelDBView(table.Schema, "customers_v", table).
		AddDecryptedColumn("name_encrypted", "name", "app.encryption_key")
	ddl, err := view.CreateDDL(base.DXDatabaseTypeOracle)
	if err != nil {
		t.Fatalf("view: %v", err)
	}
	if want := "DXLIB_CRYPTO.DECRYPT(name_encrypted, SYS_CONTEXT('APP_CTX', 'encryption_key', 4000))"; !strings.Contains(ddl, want) {
		t.Errorf("view DDL = %q; want it to hold %q", ddl, want)
	}
}

// Key source Config on Oracle read SYS_CONTEXT('USERENV', <name>), which
// holds no application setting; it is resolved and bound, as on SQL Server.
func TestModelOracleBindsTheConfigKey(t *testing.T) {
	table := customersTable(ModelDBKeySourceConfig, "app.encryption_key", ModelDBKeySourceConfig, "app.hash_salt")
	got, err := table.keyExpression(base.DXDatabaseTypeOracle, newModelArgs(base.DXDatabaseTypeOracle), "name_encrypted", ModelDBKeySourceConfig, "no_such_configuration.no_such_key")
	if err == nil {
		t.Fatalf("keyExpression = %q, nil; want MODEL_ENCRYPTION_KEY_NOT_RESOLVED for a setting that is not configured", got)
	}
	if strings.Contains(got, "USERENV") || !strings.Contains(err.Error(), "MODEL_ENCRYPTION_KEY_NOT_RESOLVED") {
		t.Errorf("keyExpression = %q, %v; want the setting resolved, never read from USERENV", got, err)
	}
}

func TestOracleCryptoSetupStatements(t *testing.T) {
	stmts, err := OracleCryptoSetupStatements("app", "App", "audit")
	if err != nil {
		t.Fatal(err)
	}
	if len(stmts) != 4 {
		t.Fatalf("got %d statements; want the spec, the body and two contexts (APP_CTX once)", len(stmts))
	}
	if !strings.HasPrefix(stmts[0], "CREATE OR REPLACE PACKAGE DXLIB_CRYPTO") || !strings.HasPrefix(stmts[1], "CREATE OR REPLACE PACKAGE BODY DXLIB_CRYPTO") {
		t.Errorf("the first two statements are %q and %q; want the package spec and body", stmts[0][:40], stmts[1][:40])
	}
	for i, want := range []string{"CREATE OR REPLACE CONTEXT APP_CTX USING DXLIB_CRYPTO", "CREATE OR REPLACE CONTEXT AUDIT_CTX USING DXLIB_CRYPTO"} {
		if stmts[2+i] != want {
			t.Errorf("statement %d = %q; want %q", 3+i, stmts[2+i], want)
		}
	}
	for _, s := range stmts {
		if strings.Contains(s, "ACCESSED GLOBALLY") {
			t.Errorf("%q: a global context would share the key between sessions", s)
		}
	}
	if !strings.HasSuffix(stmts[1], "END DXLIB_CRYPTO;") {
		t.Errorf("the package body does not end with its END; a PL/SQL unit needs it")
	}
	if strings.HasSuffix(stmts[2], ";") {
		t.Errorf("%q: a SQL statement sent through a driver must not end with ';'", stmts[2])
	}
	if _, err := OracleCryptoSetupStatements("app.key"); err == nil {
		t.Errorf("namespace app.key: no error; want only the part before the dot")
	}
	ddl, err := OracleCryptoSetupDDL()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(ddl, "\n/\n") != 2 || !strings.Contains(ddl, "CREATE OR REPLACE CONTEXT APP_CTX USING DXLIB_CRYPTO;\n") {
		t.Errorf("OracleCryptoSetupDDL = %q; want the two PL/SQL units each ended by '/' and the context by ';'", ddl)
	}
	if got := BuildCreateContextDDL(base.DXDatabaseTypeOracle, "app"); got != "CREATE OR REPLACE CONTEXT APP_CTX USING DXLIB_CRYPTO;\n" {
		t.Errorf("BuildCreateContextDDL = %q", got)
	}
}

// The one-time step checks every encrypted column before it changes any:
// rows in the format whose tag does not verify stop it, and it rolls back.
func TestEncryptOraclePlainRowsRefusesRowsThatDoNotVerify(t *testing.T) {
	table := customersTable(ModelDBKeySourceRaw, "secret-key-k1", ModelDBKeySourceRaw, "secret-salt-s1")
	db, rec := fakesql.Open("oracle", func(q string, _ []driver.NamedValue) fakesql.Result {
		if strings.HasPrefix(q, "SELECT COUNT(*)") {
			return fakesql.Result{Columns: []string{"n"}, Rows: [][]driver.Value{{int64(3)}}}
		}
		return fakesql.Result{}
	})
	n, err := table.EncryptOraclePlainRows(context.Background(), db.DB)
	if err == nil {
		t.Fatalf("EncryptOraclePlainRows = %d, nil; want the refusal", n)
	}
	for _, w := range []string{"MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY", "sales.customers", "name_encrypted", "3 rows", "nothing was changed"} {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("error %q; want it to name %q", err, w)
		}
	}
	for _, secret := range []string{"secret-key-k1", "secret-salt-s1"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error %q holds the raw key %q", err, secret)
		}
	}
	for _, c := range rec.Calls() {
		if strings.HasPrefix(c.Query, "UPDATE") {
			t.Errorf("sent %q after the check failed", c.Query)
		}
	}
	if rec.Commits != 0 || rec.Rollbacks != 1 {
		t.Errorf("commits %d, rollbacks %d; want 0 and 1", rec.Commits, rec.Rollbacks)
	}
}

// The update encrypts only the plain rows (STATE = 0), binds the key once per
// read, in the order of the text, and commits.
func TestEncryptOraclePlainRowsUpdatesOnlyPlainRows(t *testing.T) {
	table := customersTable(ModelDBKeySourceRaw, "the-key", ModelDBKeySourceRaw, "s")
	db, rec := fakesql.Open("oracle", func(q string, _ []driver.NamedValue) fakesql.Result {
		if strings.HasPrefix(q, "SELECT COUNT(*)") {
			return fakesql.Result{Columns: []string{"n"}, Rows: [][]driver.Value{{int64(0)}}}
		}
		return fakesql.Result{RowsAffected: 2}
	})
	n, err := table.EncryptOraclePlainRows(context.Background(), db.DB)
	if err != nil || n != 2 {
		t.Fatalf("EncryptOraclePlainRows = %d, %v; want 2, nil", n, err)
	}
	var update *fakesql.Call
	calls := rec.Calls()
	for i := range calls {
		if strings.HasPrefix(calls[i].Query, "UPDATE") {
			update = &calls[i]
		}
	}
	if update == nil {
		t.Fatalf("no UPDATE sent: %v", calls)
	}
	want := "UPDATE sales.customers SET name_encrypted = DXLIB_CRYPTO.ENCRYPT_PLAIN(name_encrypted, :p1) WHERE DXLIB_CRYPTO.STATE(name_encrypted, :p2) = 0"
	if update.Query != want {
		t.Errorf("UPDATE = %q; want %q", update.Query, want)
	}
	if got := fmt.Sprint(update.ArgValues()); got != "[the-key the-key]" {
		t.Errorf("UPDATE args = %s; want the key twice", got)
	}
	if rec.Commits != 1 {
		t.Errorf("commits %d; want 1", rec.Commits)
	}
}

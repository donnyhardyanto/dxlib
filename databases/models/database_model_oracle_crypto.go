package models

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
)

// The model's encrypted columns on Oracle (BUG-144) go through the PL/SQL
// package DXLIB_CRYPTO, which OracleCryptoSetupStatements creates. SQL cannot
// read DBMS_CRYPTO's constants (ORA-06553 PLS-221), and only the package an
// application context is bound to may set it (ORA-01031 otherwise), so both
// the cipher and the session key setter live in one package.
//
// Stored format, version 1, in a BLOB column:
//
//	FF 44 58 45 31 | IV (16 bytes) | ciphertext | tag (32 bytes)
//
// The first five bytes are the marker: 0xFF and "DXE1". The ciphertext is
// AES-256-CBC with PKCS#5 padding of the value's UTF-8 bytes, with a random IV
// (DBMS_CRYPTO.RANDOMBYTES). The tag is HMAC-SHA256 over all the bytes before
// it. The passphrase is not used as the key as it is: the AES key is
// HMAC-SHA256(key = the passphrase's UTF-8 bytes, message =
// "dxlib-oracle-enc-v1"), and the HMAC key is the same with
// "dxlib-oracle-mac-v1".
//
// A plain value in AL32UTF8 never holds the byte 0xFF, so it never starts
// with the marker. In a single-byte character set a plain value may start
// with 0xFF, so the marker alone does not decide: the one-time step takes a
// value as encrypted only when its marker, its length and its HMAC tag all
// verify with the configured key, and a value with the marker whose length
// or tag does not verify stops the step. The BUG-133 rehash skips a value
// that starts with the whole five-byte marker.
//
// Errors the package raises:
//
//	ORA-20144  the key does not verify the value (a wrong key, or changed data)
//	ORA-20145  the value is not in the encrypted format (a plain row: run
//	           ModelDBTable.EncryptOraclePlainRows)
//	ORA-20146  no key: the passphrase is NULL or empty (on a model view, no
//	           key is set on this connection)
//	ORA-20147  the value is too long for the package
//	ORA-20148  ENCRYPT_PLAIN was given a value already in the encrypted format
const (
	// OracleCryptoPackage is the name of the PL/SQL package the model calls.
	// databases and databases/db call the same package (db.OracleCryptoPackage).
	OracleCryptoPackage = db.OracleCryptoPackage
)

const oracleCryptoPackageSpec = `CREATE OR REPLACE PACKAGE DXLIB_CRYPTO AUTHID DEFINER AS
  -- Encrypts p_value (its AL32UTF8 bytes) in the dxlib format v1. NULL in, NULL out.
  FUNCTION ENCRYPT(p_value IN VARCHAR2, p_passphrase IN VARCHAR2) RETURN BLOB;
  -- Decrypts a value ENCRYPT wrote. NULL in, NULL out.
  FUNCTION DECRYPT(p_data IN BLOB, p_passphrase IN VARCHAR2) RETURN VARCHAR2;
  -- Encrypts a plain row (the bytes the model stored before BUG-144 was fixed).
  FUNCTION ENCRYPT_PLAIN(p_data IN BLOB, p_passphrase IN VARCHAR2) RETURN BLOB;
  -- NULL: NULL or empty; 0: plain; 1: encrypted, the key verifies;
  -- 2: in the encrypted format, the key does not verify.
  FUNCTION STATE(p_data IN BLOB, p_passphrase IN VARCHAR2) RETURN NUMBER;
  -- Sets an attribute of an application context bound to this package.
  PROCEDURE SET_CONTEXT_VALUE(p_namespace IN VARCHAR2, p_attribute IN VARCHAR2, p_value IN VARCHAR2);
END DXLIB_CRYPTO;`

const oracleCryptoPackageBody = `CREATE OR REPLACE PACKAGE BODY DXLIB_CRYPTO AS
  c_magic  CONSTANT RAW(5) := HEXTORAW('FF44584531');
  c_cipher CONSTANT PLS_INTEGER := DBMS_CRYPTO.ENCRYPT_AES256 + DBMS_CRYPTO.CHAIN_CBC + DBMS_CRYPTO.PAD_PKCS5;
  c_head   CONSTANT PLS_INTEGER := 21; -- marker 5 + IV 16
  c_tag    CONSTANT PLS_INTEGER := 32;
  c_min    CONSTANT PLS_INTEGER := 69; -- head + one AES block + tag
  c_max    CONSTANT PLS_INTEGER := 32767;

  FUNCTION derive(p_passphrase VARCHAR2, p_label VARCHAR2) RETURN RAW IS
  BEGIN
    RETURN DBMS_CRYPTO.MAC(UTL_I18N.STRING_TO_RAW(p_label, 'AL32UTF8'), DBMS_CRYPTO.HMAC_SH256,
                           UTL_I18N.STRING_TO_RAW(p_passphrase, 'AL32UTF8'));
  END derive;

  PROCEDURE need_key(p_passphrase VARCHAR2, p_what VARCHAR2) IS
  BEGIN
    IF p_passphrase IS NULL THEN
      RAISE_APPLICATION_ERROR(-20146, 'DXLIB_CRYPTO.' || p_what
        || ': no key: the passphrase is NULL or empty; for a model view, set the key on this connection first (models.WithSessionConfig)');
    END IF;
  END need_key;

  FUNCTION read_raw(p_data BLOB, p_what VARCHAR2) RETURN RAW IS
    n NUMBER := NVL(DBMS_LOB.GETLENGTH(p_data), 0);
  BEGIN
    IF n = 0 THEN
      RETURN NULL;
    END IF;
    IF n > c_max THEN
      RAISE_APPLICATION_ERROR(-20147, 'DXLIB_CRYPTO.' || p_what || ': the value is ' || n
        || ' bytes; at most ' || c_max || ' are read');
    END IF;
    RETURN DBMS_LOB.SUBSTR(p_data, n, 1);
  END read_raw;

  FUNCTION has_shape(r RAW) RETURN BOOLEAN IS
    n PLS_INTEGER := NVL(UTL_RAW.LENGTH(r), 0);
  BEGIN
    RETURN n >= c_min AND MOD(n - c_head - c_tag, 16) = 0 AND UTL_RAW.SUBSTR(r, 1, 5) = c_magic;
  END has_shape;

  FUNCTION tag_ok(r RAW, p_passphrase VARCHAR2) RETURN BOOLEAN IS
    n PLS_INTEGER := UTL_RAW.LENGTH(r);
  BEGIN
    RETURN DBMS_CRYPTO.MAC(UTL_RAW.SUBSTR(r, 1, n - c_tag), DBMS_CRYPTO.HMAC_SH256,
                           derive(p_passphrase, 'dxlib-oracle-mac-v1')) = UTL_RAW.SUBSTR(r, n - c_tag + 1, c_tag);
  END tag_ok;

  FUNCTION seal(p_plain RAW, p_passphrase VARCHAR2, p_what VARCHAR2) RETURN BLOB IS
    v_iv   RAW(16);
    v_body RAW(32767);
    v_out  BLOB;
  BEGIN
    IF UTL_RAW.LENGTH(p_plain) > c_max - c_min THEN
      RAISE_APPLICATION_ERROR(-20147, 'DXLIB_CRYPTO.' || p_what || ': the value is ' || UTL_RAW.LENGTH(p_plain)
        || ' bytes; at most ' || (c_max - c_min) || ' can be encrypted');
    END IF;
    v_iv := DBMS_CRYPTO.RANDOMBYTES(16);
    v_body := UTL_RAW.CONCAT(c_magic, v_iv,
              DBMS_CRYPTO.ENCRYPT(p_plain, c_cipher, derive(p_passphrase, 'dxlib-oracle-enc-v1'), v_iv));
    v_body := UTL_RAW.CONCAT(v_body, DBMS_CRYPTO.MAC(v_body, DBMS_CRYPTO.HMAC_SH256, derive(p_passphrase, 'dxlib-oracle-mac-v1')));
    DBMS_LOB.CREATETEMPORARY(v_out, TRUE, DBMS_LOB.CALL);
    DBMS_LOB.WRITEAPPEND(v_out, UTL_RAW.LENGTH(v_body), v_body);
    RETURN v_out;
  END seal;

  FUNCTION ENCRYPT(p_value IN VARCHAR2, p_passphrase IN VARCHAR2) RETURN BLOB IS
  BEGIN
    IF p_value IS NULL THEN
      RETURN NULL;
    END IF;
    need_key(p_passphrase, 'ENCRYPT');
    RETURN seal(UTL_I18N.STRING_TO_RAW(p_value, 'AL32UTF8'), p_passphrase, 'ENCRYPT');
  END ENCRYPT;

  FUNCTION DECRYPT(p_data IN BLOB, p_passphrase IN VARCHAR2) RETURN VARCHAR2 IS
    r RAW(32767) := read_raw(p_data, 'DECRYPT');
    n PLS_INTEGER;
  BEGIN
    IF r IS NULL THEN
      RETURN NULL;
    END IF;
    need_key(p_passphrase, 'DECRYPT');
    IF NOT has_shape(r) THEN
      RAISE_APPLICATION_ERROR(-20145, 'DXLIB_CRYPTO.DECRYPT: the value is not in the dxlib encrypted format;'
        || ' a row the model stored as plain bytes before BUG-144 was fixed is encrypted once by models.ModelDBTable.EncryptOraclePlainRows');
    END IF;
    IF NOT tag_ok(r, p_passphrase) THEN
      RAISE_APPLICATION_ERROR(-20144, 'DXLIB_CRYPTO.DECRYPT: the key does not verify this value (HMAC-SHA256 check failed):'
        || ' a wrong key, or the stored bytes were changed');
    END IF;
    n := UTL_RAW.LENGTH(r);
    RETURN UTL_I18N.RAW_TO_CHAR(
      DBMS_CRYPTO.DECRYPT(UTL_RAW.SUBSTR(r, c_head + 1, n - c_head - c_tag), c_cipher,
                          derive(p_passphrase, 'dxlib-oracle-enc-v1'), UTL_RAW.SUBSTR(r, 6, 16)),
      'AL32UTF8');
  END DECRYPT;

  FUNCTION ENCRYPT_PLAIN(p_data IN BLOB, p_passphrase IN VARCHAR2) RETURN BLOB IS
    r RAW(32767) := read_raw(p_data, 'ENCRYPT_PLAIN');
  BEGIN
    IF r IS NULL THEN
      RETURN p_data;
    END IF;
    need_key(p_passphrase, 'ENCRYPT_PLAIN');
    IF has_shape(r) THEN
      RAISE_APPLICATION_ERROR(-20148, 'DXLIB_CRYPTO.ENCRYPT_PLAIN: the value is already in the dxlib encrypted format;'
        || ' it is not encrypted twice');
    END IF;
    -- The old model stored UTL_RAW.CAST_TO_RAW(value): the database character
    -- set's bytes. They are read back as text and encrypted as AL32UTF8.
    RETURN seal(UTL_I18N.STRING_TO_RAW(UTL_RAW.CAST_TO_VARCHAR2(r), 'AL32UTF8'), p_passphrase, 'ENCRYPT_PLAIN');
  END ENCRYPT_PLAIN;

  FUNCTION STATE(p_data IN BLOB, p_passphrase IN VARCHAR2) RETURN NUMBER IS
    r RAW(32767) := read_raw(p_data, 'STATE');
  BEGIN
    IF r IS NULL THEN
      RETURN NULL;
    END IF;
    need_key(p_passphrase, 'STATE');
    IF NOT has_shape(r) THEN
      RETURN 0;
    END IF;
    IF tag_ok(r, p_passphrase) THEN
      RETURN 1;
    END IF;
    RETURN 2;
  END STATE;

  PROCEDURE SET_CONTEXT_VALUE(p_namespace IN VARCHAR2, p_attribute IN VARCHAR2, p_value IN VARCHAR2) IS
  BEGIN
    DBMS_SESSION.SET_CONTEXT(p_namespace, p_attribute, p_value);
  END SET_CONTEXT_VALUE;
END DXLIB_CRYPTO;`

// oracleContextName is the application context that holds the session
// config keys of namespace ("app" holds "app.encryption_key"): the rule of
// db.OracleSessionContext.
func oracleContextName(namespace string) string {
	return strings.ToUpper(namespace) + "_CTX"
}

// OracleCryptoSetupStatements returns the statements that create the package
// DXLIB_CRYPTO and, for each namespace (the part of a session config key
// before its first dot; "app" when none is given), an application context
// bound to it, local to each session. Each statement is sent on its own,
// without a trailing "/". Run them as the package's owner, a user with
// CREATE PROCEDURE, CREATE ANY CONTEXT and a direct grant of EXECUTE ON
// SYS.DBMS_CRYPTO (a grant through a role is not seen by a package); then:
//
//	GRANT EXECUTE ON <owner>.DXLIB_CRYPTO TO <each application user>;
//	GRANT EXECUTE ON <owner>.DXLIB_CRYPTO TO <each schema that owns a model view> WITH GRANT OPTION;
//	CREATE PUBLIC SYNONYM DXLIB_CRYPTO FOR <owner>.DXLIB_CRYPTO;  -- when the callers are not the owner
//
// The model's salted hash still calls DBMS_CRYPTO.HASH in the statement, so
// each user that writes a model table also needs EXECUTE ON SYS.DBMS_CRYPTO.
// It hashes UTL_RAW.CAST_TO_RAW(salt || value), a SQL RAW of at most 2000
// bytes (MAX_STRING_SIZE=STANDARD), so with a hash column the salt and the
// value together are at most 2000 bytes; past that the insert fails with
// ORA-06502. The package alone takes a value of up to 4000 bytes.
// InstallOracleCrypto runs these statements and checks that the package
// compiled.
func OracleCryptoSetupStatements(namespaces ...string) ([]string, error) {
	if len(namespaces) == 0 {
		namespaces = []string{"app"}
	}
	out := []string{oracleCryptoPackageSpec, oracleCryptoPackageBody}
	seen := map[string]bool{}
	for _, ns := range namespaces {
		if err := ValidateSessionConfigKey(ns); err != nil || strings.Contains(ns, ".") {
			return nil, fmt.Errorf("OracleCryptoSetupStatements: namespace %q: want the part of a session config key before its first dot (letters, digits, underscores): %v", ns, err)
		}
		name := oracleContextName(ns)
		if seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, fmt.Sprintf("CREATE OR REPLACE CONTEXT %s USING %s", name, OracleCryptoPackage))
	}
	return out, nil
}

// OracleCryptoSetupDDL is OracleCryptoSetupStatements as one SQL*Plus script:
// each PL/SQL unit ends with a line "/", each other statement with ";".
func OracleCryptoSetupDDL(namespaces ...string) (string, error) {
	stmts, err := OracleCryptoSetupStatements(namespaces...)
	if err != nil {
		return "", err
	}
	var sb strings.Builder
	for _, s := range stmts {
		sb.WriteString(s)
		if strings.HasPrefix(s, "CREATE OR REPLACE PACKAGE") {
			sb.WriteString("\n/\n\n")
		} else {
			sb.WriteString(";\n\n")
		}
	}
	return sb.String(), nil
}

// InstallOracleCrypto runs OracleCryptoSetupStatements on db, as the package's
// owner, then reads USER_ERRORS: a package body that did not compile is
// still created, and the error shows only at the first call (ORA-04063), so
// the compile errors are returned here, each with its line.
func InstallOracleCrypto(ctx context.Context, db SQLExecutor, namespaces ...string) error {
	stmts, err := OracleCryptoSetupStatements(namespaces...)
	if err != nil {
		return err
	}
	for i, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			first, _, _ := strings.Cut(s, "\n")
			return fmt.Errorf("InstallOracleCrypto: statement %d of %d (%s): %w", i+1, len(stmts), first, err)
		}
	}
	rows, err := db.QueryContext(ctx, "SELECT type, line, position, text FROM user_errors WHERE name = :1 ORDER BY type, sequence", OracleCryptoPackage)
	if err != nil {
		return fmt.Errorf("InstallOracleCrypto: read USER_ERRORS for %s: %w", OracleCryptoPackage, err)
	}
	defer func() { _ = rows.Close() }()
	var errs []string
	for rows.Next() {
		var typ, text string
		var line, pos int64
		if err := rows.Scan(&typ, &line, &pos, &text); err != nil {
			return fmt.Errorf("InstallOracleCrypto: read USER_ERRORS for %s: %w", OracleCryptoPackage, err)
		}
		errs = append(errs, fmt.Sprintf("%s line %d column %d: %s", typ, line, pos, strings.TrimSpace(text)))
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("InstallOracleCrypto: read USER_ERRORS for %s: %w", OracleCryptoPackage, err)
	}
	if len(errs) > 0 {
		return fmt.Errorf("InstallOracleCrypto: %s did not compile: %s", OracleCryptoPackage, strings.Join(errs, "; "))
	}
	return nil
}

// TxBeginner is what EncryptOraclePlainRows runs its transaction on: a
// *sql.DB, or the *sql.Conn that holds the key when the column's key source
// is DbSessionCurrentSetting (BUG-146).
type TxBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// EncryptOraclePlainRows is the one-time step for an Oracle table the model
// wrote before BUG-144 was fixed, when its encrypted columns held the plain
// value's bytes. In one transaction it encrypts, with each column's
// configured key, every row whose column is not in the encrypted format
// (DXLIB_CRYPTO.STATE = 0), and returns how many column values it encrypted.
//
// It is safe to run twice: a value counts as encrypted only when it has the
// format's marker and length and its HMAC tag verifies with the configured
// key (STATE = 1), and such a value is left alone, so a second run encrypts
// nothing. A value with the marker whose tag does not verify (STATE = 2: a
// wrong key configured, or a value another key wrote) stops the step before
// anything changes, with an error that names the table, the column and the
// count. NULL and empty values are left alone.
//
// The hash columns are not touched: the BUG-133 rehash (README, "Re-encrypt
// rows written before the fix", oracle.sql) reads the plain bytes, so it runs
// before this step. Stop the writers first, and create the package
// (OracleCryptoSetupStatements) before. A key source DbSessionCurrentSetting
// is read from db's session, so pass the *sql.Conn that holds it.
//
// A table the model does not describe (one the databases or tables package
// writes) takes EncryptOraclePlainColumns.
func (t *ModelDBTable) EncryptOraclePlainRows(ctx context.Context, db TxBeginner) (n int64, err error) {
	const ora = base.DXDatabaseTypeOracle
	var columns []oraclePlainColumn
	for _, name := range t.getOrderedFields() {
		f := t.Fields[name]
		if f.DecryptedFieldName != "" && f.EncryptionKeyValue != "" {
			name, f := name, f
			columns = append(columns, oraclePlainColumn{
				name:    name,
				source:  f.EncryptionKeySource,
				setting: keySettingForError(f),
				key: func(bound *modelArgs) (string, error) {
					return t.keyExpression(ora, bound, name, f.EncryptionKeySource, f.EncryptionKeyValue)
				},
			})
		}
	}
	if len(columns) == 0 {
		return 0, nil
	}
	tableName := t.referenceName(ora)

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("EncryptOraclePlainRows: table=%s: begin the transaction: %w", tableName, err)
	}
	defer func() {
		if err != nil {
			if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
				err = fmt.Errorf("%w (and the rollback failed: %v)", err, rbErr)
			}
		}
	}()

	n, err = encryptOraclePlainColumns(ctx, tx, "EncryptOraclePlainRows", tableName, columns)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("EncryptOraclePlainRows: table=%s: commit: %w", tableName, err)
	}
	return n, nil
}

// OracleStepExecutor is what EncryptOraclePlainColumns runs on: a *sql.Tx,
// or a transaction that embeds one (*sqlx.Tx).
type OracleStepExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// OracleSessionKeyColumn names an encrypted column for
// EncryptOraclePlainColumns and the session config key ("app.encryption_key")
// whose value in the session is the column's key.
type OracleSessionKeyColumn struct {
	Column     string
	SessionKey string
}

// EncryptOraclePlainColumns is the one-time step of EncryptOraclePlainRows
// for an Oracle table the model does not describe: a table the databases or
// tables package wrote before BUG-151 was fixed, when its encrypted columns
// held the plain value's bytes. It reads each column's key from the session
// (SYS_CONTEXT, where databases.DXDatabaseTx.TxSetSessionKey sets it), so
// tx must be a transaction whose session holds every key named.
//
// It runs on tx and neither begins nor commits: the caller's transaction
// holds the change, and the caller commits it or rolls it back. It is safe to
// run twice, as EncryptOraclePlainRows is: it first checks every column, and
// a value in the encrypted format that the key does not verify stops it
// before anything changes, with MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY
// naming the table, the column, the count and the session key's name (never
// its value). The table and column names must be identifiers, and each
// session key a valid session config key.
func EncryptOraclePlainColumns(ctx context.Context, tx OracleStepExecutor, tableName string, columns []OracleSessionKeyColumn) (int64, error) {
	const ora = base.DXDatabaseTypeOracle
	if err := db.CheckIdentifier(ora, tableName); err != nil {
		return 0, fmt.Errorf("EncryptOraclePlainColumns: table %q: %w", tableName, err)
	}
	var cols []oraclePlainColumn
	seen := map[string]bool{}
	for _, c := range columns {
		if err := db.CheckIdentifier(ora, c.Column); err != nil {
			return 0, fmt.Errorf("EncryptOraclePlainColumns: table=%s column %q: %w", tableName, c.Column, err)
		}
		if err := ValidateSessionConfigKey(c.SessionKey); err != nil {
			return 0, fmt.Errorf("EncryptOraclePlainColumns: table=%s column=%s: session key: %w", tableName, c.Column, err)
		}
		if seen[c.Column] {
			continue
		}
		seen[c.Column] = true
		keyExpr := db.OracleSessionKeyExpression(c.SessionKey)
		cols = append(cols, oraclePlainColumn{
			name:    c.Column,
			source:  ModelDBKeySourceDbSessionCurrentSetting,
			setting: c.SessionKey,
			key:     func(*modelArgs) (string, error) { return keyExpr, nil },
		})
	}
	if len(cols) == 0 {
		return 0, nil
	}
	return encryptOraclePlainColumns(ctx, tx, "EncryptOraclePlainColumns", tableName, cols)
}

// oraclePlainColumn is one encrypted column of the one-time step: its name,
// where its key comes from (for the error text; setting is never a raw key),
// and the SQL that reads the key, binding what it needs into bound.
type oraclePlainColumn struct {
	name    string
	source  ModelDBKeySource
	setting string
	key     func(bound *modelArgs) (string, error)
}

// encryptOraclePlainColumns checks every column, then encrypts the plain
// values of each, on tx. who names the caller in the error texts.
func encryptOraclePlainColumns(ctx context.Context, tx OracleStepExecutor, who string, tableName string, columns []oraclePlainColumn) (int64, error) {
	const ora = base.DXDatabaseTypeOracle
	for _, col := range columns {
		bound := newModelArgs(ora)
		keyExpr, err := col.key(bound)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", who, err)
		}
		// language=text
		q := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s.STATE(%s, %s) = 2", tableName, OracleCryptoPackage, col.name, keyExpr)
		var bad int64
		if err := tx.QueryRowContext(ctx, q, bound.send()...).Scan(&bad); err != nil {
			return 0, fmt.Errorf("%s: table=%s column=%s: check the encrypted rows: %w", who, tableName, col.name, err)
		}
		if bad > 0 {
			return 0, fmt.Errorf("MODEL_ORACLE_ENCRYPTED_ROWS_DO_NOT_VERIFY: table=%s column=%s: %d rows are in the encrypted format but do not verify with the configured key (source=%s setting=%s): a wrong key, or rows another key wrote; nothing was changed", tableName, col.name, bad, keySourceName(col.source), col.setting)
		}
	}

	var n int64
	for _, col := range columns {
		bound := newModelArgs(ora)
		// The key is read twice; on Oracle each read is its own placeholder,
		// bound in the order of the text.
		setKey, err := col.key(bound)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", who, err)
		}
		whereKey, err := col.key(bound)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", who, err)
		}
		// language=text
		q := fmt.Sprintf("UPDATE %s SET %s = %s.ENCRYPT_PLAIN(%s, %s) WHERE %s.STATE(%s, %s) = 0",
			tableName, col.name, OracleCryptoPackage, col.name, setKey, OracleCryptoPackage, col.name, whereKey)
		res, err := tx.ExecContext(ctx, q, bound.send()...)
		if err != nil {
			return 0, fmt.Errorf("%s: table=%s column=%s: encrypt the plain rows: %w", who, tableName, col.name, err)
		}
		c, err := res.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("%s: table=%s column=%s: count the encrypted rows: %w", who, tableName, col.name, err)
		}
		n += c
	}
	return n, nil
}

// keySettingForError names the setting a key comes from for an error text.
// For ModelDBKeySourceRaw the value is the key itself, so it is never shown.
func keySettingForError(f *ModelDBField) string {
	if f.EncryptionKeySource == ModelDBKeySourceRaw {
		return "<raw key, not shown>"
	}
	return f.EncryptionKeyValue
}

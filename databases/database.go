package databases

import (
	"context"
	"database/sql"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/errors"
	mssql "github.com/microsoft/go-mssqldb"
	goOra "github.com/sijms/go-ora/v2"

	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/donnyhardyanto/dxlib/databases/sqlfile"
	_ "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
	_ "github.com/microsoft/go-mssqldb"
	_ "github.com/sijms/go-ora/v2"
	"golang.org/x/sync/singleflight"

	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	json2 "github.com/donnyhardyanto/dxlib/utils/json"
)

func init() {
	sql.Register("postgres", stdlib.GetDefaultDriver())
}

type DXDatabaseEventFunc func(dm *DXDatabase, err error)

// DXDatabaseCredentialProvider returns the user name and password for one new
// connection. It is called for every connection the pool opens, so a
// credential that changes (a database lease renewed into a new user, a
// rotated password) is used from the next connection on. It must not return
// an error text holding the password.
type DXDatabaseCredentialProvider func(ctx context.Context) (userName string, password string, err error)

type DXDatabaseTx struct {
	*sqlx.Tx
	Database *DXDatabase
	Log      *log.DXLog
	Ctx      context.Context
}
type DXDatabaseTxCallback func(dtx *DXDatabaseTx) (err error)

type DXOrderByDirection string

const (
	DXOrderByDirectionAsc  DXOrderByDirection = "ASC"
	DXOrderByDirectionDesc DXOrderByDirection = "DESC"
)

var DXOrderByDirectionEnumSetAll = []any{DXOrderByDirectionAsc, DXOrderByDirectionDesc}

type DXOrderByNullPlacement string

const (
	DXOrderByNullPlacementFirst DXOrderByNullPlacement = "FIRST"
	DXOrderByNullPlacementLast  DXOrderByNullPlacement = "LAST"
)

var DXOrderByNullPlacementEnumSetAll = []any{DXOrderByNullPlacementFirst, DXOrderByNullPlacementLast}

type DXDatabaseTxIsolationLevel = sql.IsolationLevel

const (
	LevelDefault DXDatabaseTxIsolationLevel = iota
	LevelReadUncommitted
	LevelReadCommitted
	LevelWriteCommitted
	LevelRepeatableRead
	LevelSnapshot
	LevelSerializable
	LevelLinearizable
)

type DXDatabase struct {
	NameId                       string
	IsConfigured                 bool
	DatabaseType                 base.DXDatabaseType
	Address                      string
	UserName                     string
	UserPassword                 string
	DatabaseName                 string
	ConnectionOptions            string
	IsConnectAtStart             bool
	MustConnected                bool
	Connected                    bool
	Connection                   *sqlx.DB
	PgxPool                      *pgxpool.Pool
	ConnectionString             string
	NonSensitiveConnectionString string
	OnCannotConnect              DXDatabaseEventFunc
	CreateScriptFiles            []string
	// CredentialProvider, when set, supplies the user name and password of
	// every new connection in place of UserName and UserPassword, and
	// RotateCredentials retires the connections opened with the previous
	// ones. PostgreSQL only: Connect refuses it for the other engines.
	CredentialProvider   DXDatabaseCredentialProvider
	ConcurrencySemaphore chan struct{} // Adjust number based on your DB max_connections

	// Pool configuration
	PoolMaxOpenConns           int // Maximum open connections (0 = unlimited)
	PoolMaxIdleConns           int // Maximum idle connections
	PoolConnMaxLifetimeMinutes int // Maximum connection lifetime in minutes
	PoolConnMaxIdleTimeMinutes int // Maximum idle time in minutes before close

	connecting singleflight.Group // the attempt of Connect that runs now
}

func (d *DXDatabase) EnsureConnection() (err error) {
	if d.Connection == nil {
		err = d.Connect()
		if err != nil {
			return err
		}
	}
	if !d.Connected {
		err = d.Connect()
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *DXDatabase) TransactionBegin(ctx context.Context, isolationLevel DXDatabaseTxIsolationLevel) (dtx *DXDatabaseTx, err error) {
	err = d.EnsureConnection()
	if err != nil {
		return nil, err
	}

	driverName := base.NormalizeDriverName(d.Connection.DriverName())
	switch driverName {
	case "oracle":
		tx, err := d.Connection.BeginTxx(ctx, &sql.TxOptions{
			ReadOnly: false,
		})
		if err != nil {
			return nil, err
		}
		dtx = &DXDatabaseTx{
			Tx:       tx,
			Database: d,
			Log:      &log.Log,
			Ctx:      ctx,
		}
		return dtx, nil
	default:
	}

	tx, err := d.Connection.BeginTxx(ctx, &sql.TxOptions{
		Isolation: isolationLevel,
		ReadOnly:  false,
	})
	if err != nil {
		return nil, err
	}
	dtx = &DXDatabaseTx{
		Tx:       tx,
		Database: d,
		Log:      &log.Log,
		Ctx:      ctx,
	}
	return dtx, nil
}

// Finish commits if no error, rollbacks if error
func (dtx *DXDatabaseTx) Finish(l *log.DXLog, err error) {
	if err != nil {
		err2 := dtx.Rollback()
		if err2 != nil {
			l.Errorf(err, "ROLLBACK_ERROR:%+v", err2)
		}
	} else {
		err2 := dtx.Commit()
		if err2 != nil {
			l.Errorf(err2, "COMMIT_ERROR:%+v", err2)
		}
	}
}

func (d *DXDatabase) CheckConnection() (err error) {
	err = d.EnsureConnection()
	if err != nil {
		return err
	}

	// Another caller can replace the pool while this one is pinged; the answer
	// is then about a pool that is not used any more.
	connection := d.Connection
	setConnected := func(connected bool) {
		if d.Connection == connection {
			d.Connected = connected
		}
	}
	dbConn, err := connection.Conn(context.Background())
	if err != nil {
		setConnected(false)
		return errors.Wrapf(err, "databases %v CheckConnection() failed", d.NameId)
	}
	defer func() {
		_ = dbConn.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	if err := dbConn.PingContext(ctx); err != nil {
		setConnected(false)
		return errors.Wrapf(err, "Database %v ping failed", d.NameId)
	}
	setConnected(true)
	return errors.Wrapf(err, "Dßatabase %s ping success", d.NameId)
}

func (d *DXDatabase) CheckConnectionAndReconnect() (err error) {
	tryReconnect := false
	if d.Connected {
		err = d.CheckConnection()
		if err != nil {
			tryReconnect = true
		}
		if !d.Connected {
			tryReconnect = true
		}
	} else {
		tryReconnect = true
	}
	if tryReconnect {
		time.Sleep(2 * time.Second)
		err = d.Connect()
		if err != nil {
			return err
		}
	}

	return nil
}

func (d *DXDatabase) ExecuteScript(s *DXDatabaseScript) (err error) {
	err = d.EnsureConnection()
	if err != nil {
		return err
	}

	_, err = s.Execute(d)
	if err != nil {
		return err
	}
	return nil
}

func (d *DXDatabase) GetNonSensitiveConnectionString() string {
	return fmt.Sprintf("%s://%s/%s", d.DatabaseType.String(), d.Address, d.DatabaseName)
}

func (d *DXDatabase) GetConnectionString() (s string, err error) {
	switch d.DatabaseType {
	case base.DXDatabaseTypePostgreSQL:
		host, portAsString, err := net.SplitHostPort(d.Address)
		if err != nil {
			return "", err
		}
		if d.CredentialProvider != nil {
			// The user and password come from the provider per connection.
			s = fmt.Sprintf("host=%s port=%s dbname=%s %s", quotePostgresValue(host), quotePostgresValue(portAsString), quotePostgresValue(d.DatabaseName), d.ConnectionOptions)
		} else {
			s = fmt.Sprintf("user=%s password=%s host=%s port=%s dbname=%s %s", quotePostgresValue(d.UserName), quotePostgresValue(d.UserPassword),
				quotePostgresValue(host), quotePostgresValue(portAsString), quotePostgresValue(d.DatabaseName), d.ConnectionOptions)
		}
	case base.DXDatabaseTypeSQLServer:
		host, portAsString, err := net.SplitHostPort(d.Address)
		if err != nil {
			return "", err
		}
		// go-mssqldb ADO connection-string keyword is "database" (singular); the
		// prior "databases=" was unrecognized, so the driver silently fell back to
		// the login's default DB (master) instead of the requested one.
		s = fmt.Sprintf("server=%s;port=%s;user id=%s;password=%s;database=%s;%s", quoteADOValue(host), quoteADOValue(portAsString),
			quoteADOValue(d.UserName), quoteADOValue(d.UserPassword), quoteADOValue(d.DatabaseName), d.ConnectionOptions)
	case base.DXDatabaseTypeOracle:
		host, portAsString, err := net.SplitHostPort(d.Address)
		if err != nil {
			return "", err
		}
		portInt, err := strconv.Atoi(portAsString)
		if err != nil {
			return "", err
		}
		urlOptions := map[string]string{
			//	"SERVICE_NAME": d.DatabaseName,
		}
		s = goOra.BuildUrl(host, portInt, d.DatabaseName, d.UserName, d.UserPassword, urlOptions)
	case base.DXDatabaseTypeMariaDB:
		host, portAsString, err := net.SplitHostPort(d.Address)
		if err != nil {
			return "", err
		}
		// go-sql-driver/mysql DSN: user:pass@tcp(host:port)/dbname[?options].
		// parseTime=true so DATETIME/TIMESTAMP columns scan as time.Time — the
		// driver's default returns []byte, which JSON-serializes as base64 in
		// every timestamp read (matching how the other engines already behave).
		// An explicit parseTime in ConnectionOptions still wins (appended last).
		s = fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?parseTime=true", d.UserName, d.UserPassword, host, portAsString, d.DatabaseName)
		if d.ConnectionOptions != "" {
			s += "&" + d.ConnectionOptions
		}
	default:
		err = errors.Errorf("configuration is unusable, value of database_type field of databases %s configuration is not supported (%s)", d.NameId, s)
	}
	return s, err
}

// quotePostgresValue quotes one value of a PostgreSQL key=value connection
// string: single quotes, with a backslash before each quote and backslash, so
// a space, quote or "key=" in a password cannot end the value (BUG-123).
func quotePostgresValue(v string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(v) + "'"
}

// quoteADOValue quotes one value of an ADO connection string (SQL Server):
// double quotes, with each double quote doubled, so a ';' in a password
// cannot end the value (BUG-123).
func quoteADOValue(v string) string {
	return `"` + strings.ReplaceAll(v, `"`, `""`) + `"`
}

func (d *DXDatabase) ApplyFromConfiguration() (err error) {
	if !d.IsConfigured {
		log.Log.Infof("Configuring to Database %s... start", d.NameId)
		configurationData, ok := configuration.Manager.Configurations["storage"]
		if !ok {
			return errors.Errorf("storage configuration %s not found", d.NameId)
		}
		m := *(configurationData.Data)
		databaseConfiguration, ok := m[d.NameId].(utils.JSON)
		if !ok {
			if d.MustConnected {
				return errors.Errorf("databases %s configuration not found", d.NameId)
			} else {
				return errors.Errorf("manager is unusable, databases %s configuration not found", d.NameId)
			}
		}
		n, ok := databaseConfiguration["nameid"].(string)
		if ok {
			d.NameId = n
		}
		b, ok := databaseConfiguration["must_connected"].(bool)
		if ok {
			d.MustConnected = b
		}
		b, ok = databaseConfiguration["is_connect_at_start"].(bool)
		if ok {
			d.IsConnectAtStart = b
		}
		s, ok := databaseConfiguration["database_type"].(string)
		if !ok {
			if d.MustConnected {
				return errors.Errorf("mandatory database_type field value in databases %s configuration is not supported (%v)", d.NameId, s)
			} else {
				return errors.Errorf("configuration is unusable, mandatory database_type field value databases %s configuration  is not supported (%v)", d.NameId, s)
			}
		}
		d.DatabaseType = base.StringToDXDatabaseType(s)
		if !d.DatabaseType.IsValid() {
			if d.MustConnected {
				return errors.Errorf("mandatory value of database_type field of Database %s configuration is not supported (%s)", d.NameId, s)
			} else {
				return errors.Errorf("configuration is unusable, value of database_type field of databases %s configuration is not supported (%s)", d.NameId, s)
			}
		}
		d.Address, ok = databaseConfiguration["address"].(string)
		if !ok {
			if d.MustConnected {
				return errors.Errorf("mandatory address field in Database %s configuration not exist", d.NameId)
			} else {
				return errors.Errorf("configuration is unusable, mandatory address field in databases %s configuration not exist", d.NameId)
			}
		}
		d.UserName, err = configurationData.GetStringFromSubMap(d.NameId, "user_name")
		if err != nil {
			d.UserName, ok = databaseConfiguration["user_name"].(string)
			if !ok && d.CredentialProvider == nil {
				if d.MustConnected {
					return errors.Errorf("mandatory user_name field in Database %s configuration not exist", d.NameId)
				} else {
					return errors.Errorf("configuration is unusable, mandatory user_name field in Database %s configuration not exist", d.NameId)
				}
			}
		}
		d.UserPassword, err = configurationData.GetStringFromSubMap(d.NameId, "user_password")
		if err != nil {
			d.UserPassword, ok = databaseConfiguration["user_password"].(string)
			if !ok && d.CredentialProvider == nil {
				if d.MustConnected {
					return errors.Errorf("mandatory user_password field in Database %s configuration not exist", d.NameId)
				} else {
					return errors.Errorf("configuration is unusable, mandatory user_password field in Database %s configuration not exist", d.NameId)
				}
			}
		}
		d.DatabaseName, ok = databaseConfiguration["database_name"].(string)
		if !ok {
			if d.MustConnected {
				return errors.Errorf("mandatory database_name field in Database %s configuration not exist", d.NameId)
			} else {
				return errors.Errorf("configuration is unusable, mandatory database_name field in Database %s configuration not exist", d.NameId)
			}
		}
		d.CreateScriptFiles = d.scriptFilesSetting(databaseConfiguration, "create_script_files")
		d.ConnectionOptions, _ = databaseConfiguration["connection_options"].(string)

		// Pool configuration with defaults. A configuration file decodes
		// numbers as float64 and lists as []any, so both are read with
		// helpers; a value that cannot be used is reported and the default
		// kept, never dropped without a word (BUG-120).
		d.PoolMaxOpenConns = d.poolSetting(databaseConfiguration, "pool_max_open_conns", 5)
		d.PoolMaxIdleConns = d.poolSetting(databaseConfiguration, "pool_max_idle_conns", 3)
		d.PoolConnMaxLifetimeMinutes = d.poolSetting(databaseConfiguration, "pool_conn_max_lifetime_minutes", 60)
		d.PoolConnMaxIdleTimeMinutes = d.poolSetting(databaseConfiguration, "pool_conn_max_idle_time_minutes", 30)

		d.NonSensitiveConnectionString = d.GetNonSensitiveConnectionString()
		d.ConnectionString, err = d.GetConnectionString()
		if err != nil {
			// A database that is neither must_connected nor is_connect_at_start
			// (e.g. a demo/compat-check target, or simply unconfigured in this
			// environment) is documented to be listable without blocking boot.
			// ConnectAllAtStart calls ApplyFromConfiguration for EVERY registered
			// database before checking IsConnectAtStart, so an unusable address
			// here must not fail the whole process — only a database that will
			// actually be dialed now needs a working connection string.
			if !d.MustConnected && !d.IsConnectAtStart {
				log.Log.Warnf("Database %s has an unusable address (%s) but is not required to connect at start -- continuing without a connection string: %s", d.NameId, d.Address, err.Error())
				err = nil
			} else {
				return err
			}
		} else {
			log.Log.Infof("Connecting to Database %s... done", d.NonSensitiveConnectionString)
		}
		d.IsConfigured = true
		log.Log.Infof("Configuring to Database %s... done", d.NameId)
	}
	return nil
}

// poolSetting reads one optional pool setting of the database configuration
// block. An absent key gives defaultValue. A value that is not a whole number
// from 0 up is logged as a warning naming the key and also gives defaultValue.
func (d *DXDatabase) poolSetting(databaseConfiguration utils.JSON, key string, defaultValue int) int {
	if _, present := databaseConfiguration[key]; !present {
		return defaultValue
	}
	v, err := json2.GetNumber[int](databaseConfiguration, key)
	if err == nil && v < 0 {
		err = errors.Errorf("can not get %q: %d is negative", key, v)
	}
	if err != nil {
		log.Log.Warnf("Database %s configuration: %s is not used, the default %d applies (%v)", d.NameId, key, defaultValue, err)
		return defaultValue
	}
	return v
}

// scriptFilesSetting reads an optional list of file names. A configuration
// file gives []any; a value that is not a list of strings is logged as a
// warning naming the key and gives none.
func (d *DXDatabase) scriptFilesSetting(databaseConfiguration utils.JSON, key string) []string {
	raw, present := databaseConfiguration[key]
	if !present || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case []string:
		return v
	case []any:
		r := make([]string, 0, len(v))
		for i, item := range v {
			name, ok := item.(string)
			if !ok {
				log.Log.Warnf("Database %s configuration: %s is not used, item %d is %T, not a file name", d.NameId, key, i, item)
				return nil
			}
			r = append(r, name)
		}
		return r
	default:
		log.Log.Warnf("Database %s configuration: %s is not used, it is %T, not a list of file names", d.NameId, key, raw)
		return nil
	}
}

// CheckIsErrorBecauseDbNotExist tells whether err says the configured
// database does not exist. PostgreSQL only: SQLSTATE 3D000, or its message
// `database "<name>" does not exist` when the error carries no code.
func (d *DXDatabase) CheckIsErrorBecauseDbNotExist(err error) bool {
	if err == nil {
		return false
	}
	switch d.DatabaseType {
	case base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypePostgresSQLV2:
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			return pgErr.Code == "3D000"
		}
		return strings.Contains(err.Error(), `database "`+d.DatabaseName+`" does not exist`)
	default:
		return false
	}
}

// closePool closes a pool that no field refers to: the one of a failed attempt
// (BUG-121), or the one that Connect replaced (BUG-191).
func (d *DXDatabase) closePool(connection *sqlx.DB, pool *pgxpool.Pool) {
	if connection != nil {
		if err := connection.Close(); err != nil {
			log.Log.Warnf("Database %s/%s: closing a pool that is not used any more: %v", d.NameId, d.NonSensitiveConnectionString, err)
		}
	}
	if pool != nil {
		pool.Close()
	}
}

// Connect opens a pool when Connected is false. When the new pool answers, it
// takes the place of the one of before, which is closed; a failed attempt
// leaves that one in place. Callers that arrive while an attempt runs wait for
// it and get its result.
func (d *DXDatabase) Connect() (err error) {
	_, err, _ = d.connecting.Do("", func() (any, error) {
		return nil, d.connect()
	})
	return err
}

func (d *DXDatabase) connect() (err error) {
	if !d.Connected {
		log.Log.Infof("Connecting to databases %s/%s... start", d.NameId, d.NonSensitiveConnectionString)

		isPostgreSQL := (d.DatabaseType == base.DXDatabaseTypePostgreSQL ||
			d.DatabaseType == base.DXDatabaseTypePostgresSQLV2)

		var connection *sqlx.DB
		var connectionPool *pgxpool.Pool

		if d.CredentialProvider != nil && !isPostgreSQL {
			return errors.Errorf("database %s/%s: CredentialProvider is supported for PostgreSQL only, not %s", d.NameId, d.NonSensitiveConnectionString, d.DatabaseType.String())
		}
		if d.CredentialProvider != nil && d.ConnectionString == "" {
			d.ConnectionString, err = d.GetConnectionString()
			if err != nil {
				return errors.Wrapf(err, "database %s/%s: connection string", d.NameId, d.NonSensitiveConnectionString)
			}
		}

		if isPostgreSQL {
			// PostgreSQL: Use pgxpool for connection management
			log.Log.Infof("Using pgxpool for PostgreSQL database %s", d.NameId)

			poolConfig, err := pgxpool.ParseConfig(d.ConnectionString)
			if err != nil {
				if d.MustConnected {
					log.Log.Fatalf("Invalid connection string for databases %s/%s (%s)", d.NameId, d.NonSensitiveConnectionString, err.Error())
					return nil
				} else {
					return errors.Wrapf(err, "Invalid connection string for databases %s/%s", d.NameId, d.NonSensitiveConnectionString)
				}
			}

			// Map existing pool configuration to pgxpool settings
			if d.PoolMaxOpenConns > 0 {
				poolConfig.MaxConns = int32(d.PoolMaxOpenConns)
			}
			if d.PoolMaxIdleConns > 0 {
				poolConfig.MinConns = int32(d.PoolMaxIdleConns)
			}
			if d.PoolConnMaxLifetimeMinutes > 0 {
				poolConfig.MaxConnLifetime = time.Duration(d.PoolConnMaxLifetimeMinutes) * time.Minute
			}
			if d.PoolConnMaxIdleTimeMinutes > 0 {
				poolConfig.MaxConnIdleTime = time.Duration(d.PoolConnMaxIdleTimeMinutes) * time.Minute
			}
			poolConfig.HealthCheckPeriod = 1 * time.Minute
			if d.CredentialProvider != nil {
				poolConfig.BeforeConnect = d.beforeConnectWithProvider
			}
			poolConfig.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeDescribeExec

			log.Log.Infof("pgxpool config for %s: MaxConns=%d, MinConns=%d, MaxLifetime=%dm, MaxIdleTime=%dm",
				d.NameId, poolConfig.MaxConns, poolConfig.MinConns, d.PoolConnMaxLifetimeMinutes, d.PoolConnMaxIdleTimeMinutes)

			pool, err := pgxpool.NewWithConfig(context.Background(), poolConfig)
			if err != nil {
				if d.MustConnected {
					log.Log.Fatalf("Cannot create pgxpool for databases %s/%s (%s)", d.NameId, d.NonSensitiveConnectionString, err.Error())
					return nil
				} else {
					return errors.Wrapf(err, "Cannot create pgxpool for databases %s/%s", d.NameId, d.NonSensitiveConnectionString)
				}
			}
			connectionPool = pool

			// Derive *sql.DB from pgxpool, then wrap with sqlx
			sqlDB := stdlib.OpenDBFromPool(pool)
			connection = sqlx.NewDb(sqlDB, "postgres")
		} else {
			// Non-PostgreSQL: Use traditional sqlx.Open approach
			connection, err = sqlx.Open(d.DatabaseType.Driver(), d.ConnectionString)
			if err != nil {
				if d.MustConnected {
					log.Log.Fatalf("Invalid parameters to open databases %s/%s (%s)", d.NameId, d.NonSensitiveConnectionString, err.Error())
					return nil
				} else {
					return errors.Wrapf(err, "Invalid parameters to open databases %s/%s", d.NameId, d.NonSensitiveConnectionString)
				}
			}

			// Apply pool configuration via database/sql methods (non-PostgreSQL only)
			if d.PoolMaxOpenConns > 0 {
				connection.SetMaxOpenConns(d.PoolMaxOpenConns)
			}
			if d.PoolMaxIdleConns > 0 {
				connection.SetMaxIdleConns(d.PoolMaxIdleConns)
			}
			if d.PoolConnMaxLifetimeMinutes > 0 {
				connection.SetConnMaxLifetime(time.Duration(d.PoolConnMaxLifetimeMinutes) * time.Minute)
			}
			if d.PoolConnMaxIdleTimeMinutes > 0 {
				connection.SetConnMaxIdleTime(time.Duration(d.PoolConnMaxIdleTimeMinutes) * time.Minute)
			}
			log.Log.Infof("Pool config for %s: MaxOpen=%d, MaxIdle=%d, MaxLifetime=%dm, MaxIdleTime=%dm",
				d.NameId, d.PoolMaxOpenConns, d.PoolMaxIdleConns, d.PoolConnMaxLifetimeMinutes, d.PoolConnMaxIdleTimeMinutes)
		}

		err = connection.Ping()
		if err != nil {
			d.closePool(connection, connectionPool)
			if d.OnCannotConnect != nil {
				d.connecting.Forget("") // it may call Connect again
				d.OnCannotConnect(d, err)
			}
			if d.MustConnected {
				log.Log.Fatalf("Cannot connect and ping to databases %s/%s (%s)", d.NameId, d.NonSensitiveConnectionString, err.Error())
				return nil
			} else {
				return errors.Wrapf(err, "Cannot connect and ping to databases %s/%s", d.NameId, d.NonSensitiveConnectionString)
			}
		}
		replacedConnection, replacedPool := d.Connection, d.PgxPool
		d.Connection, d.PgxPool = connection, connectionPool
		d.Connected = true
		// In the background: pgxpool closes only when its last connection is
		// back, and the caller can hold one of them in a transaction.
		go d.closePool(replacedConnection, replacedPool)
		log.Log.Infof("Connecting to databases %s/%s... done CONNECTED", d.NameId, d.NonSensitiveConnectionString)
	}
	return nil
}

// beforeConnectWithProvider sets the user and password of one new pgx
// connection from CredentialProvider.
func (d *DXDatabase) beforeConnectWithProvider(ctx context.Context, cc *pgx.ConnConfig) error {
	userName, password, err := d.CredentialProvider(ctx)
	if err != nil {
		return errors.Wrapf(err, "database %s/%s: credential provider", d.NameId, d.NonSensitiveConnectionString)
	}
	if userName == "" {
		return errors.Errorf("database %s/%s: credential provider returned an empty user name", d.NameId, d.NonSensitiveConnectionString)
	}
	cc.User = userName
	cc.Password = password
	return nil
}

// RotateCredentials retires every connection opened with the credentials
// CredentialProvider returned before: idle connections are closed at once,
// connections in use are closed when their query or transaction gives them
// back, so no request in flight fails for it. Connections opened from then on
// ask CredentialProvider again. Call it when the credential changed (a lease
// replaced by a new one); a lease renewed with the same user needs nothing.
// Before Connect it does nothing: the first connections ask the provider.
func (d *DXDatabase) RotateCredentials() error {
	if d.CredentialProvider == nil {
		return errors.Errorf("database %s/%s: RotateCredentials needs a CredentialProvider", d.NameId, d.NonSensitiveConnectionString)
	}
	if d.PgxPool == nil {
		return nil
	}
	d.PgxPool.Reset()
	log.Log.Infof("Database %s/%s: credentials rotated, connections of the previous credentials close as they are released", d.NameId, d.NonSensitiveConnectionString)
	return nil
}

func (d *DXDatabase) Disconnect() (err error) {
	if d.Connected || d.Connection != nil {
		log.Log.Infof("Disconnecting to databases %s/%s... start", d.NameId, d.NonSensitiveConnectionString)
		err := (*d.Connection).Close()
		if err != nil {
			return errors.Wrapf(err, "Disconnecting to databases %s/%s error", d.NameId, d.NonSensitiveConnectionString)
		}
		d.Connection = nil

		// Close pgxpool if PostgreSQL
		if d.PgxPool != nil {
			d.PgxPool.Close()
			log.Log.Infof("Closed pgxpool for databases %s", d.NameId)
			d.PgxPool = nil
		}

		d.Connected = false
		log.Log.Infof("Disconnecting to databases %s/%s... done DISCONNECTED", d.NameId, d.NonSensitiveConnectionString)
	}
	return nil
}

func (d *DXDatabase) ExecuteFile(filename string) (r sql.Result, err error) {
	err = d.CheckConnectionAndReconnect()
	if err != nil {
		return nil, err
	}

	defer func() {
		if err != nil {
			_ = errors.Wrapf(err, "Error executing file %s", filename)
		}
	}()

	driverName := base.NormalizeDriverName(d.Connection.DriverName())
	switch driverName {
	case "sqlserver", "postgres", "oracle", "mariadb":
		log.Log.Infof("Executing SQL file %s... start", filename)

		sqlFile := sqlfile.New()

		// Load a single file
		err = sqlFile.File(filename)
		if err != nil {
			return nil, err
		}

		// Execute the queries
		_, err = sqlFile.Exec(d.Connection.DB)
		if err != nil {
			return nil, err
		}

	default:
		return nil, errors.Errorf("ExecuteFile: unsupported driver %q", driverName)
	}
	log.Log.Info("SQL script executed successfully!")
	return r, nil

}

// ExecuteSQLContent executes SQL from string content (for embedded SQL)
func (d *DXDatabase) ExecuteSQLContent(content string) (r sql.Result, err error) {
	err = d.CheckConnectionAndReconnect()
	if err != nil {
		return nil, err
	}

	defer func() {
		if err != nil {
			_ = errors.Wrapf(err, "Error executing SQL content")
		}
	}()

	driverName := base.NormalizeDriverName(d.Connection.DriverName())
	switch driverName {
	case "sqlserver", "postgres", "oracle", "mariadb":
		log.Log.Info("Executing SQL content... start")
		sqlFile := sqlfile.New()

		// Load from content
		err = sqlFile.Content(content)
		if err != nil {
			return nil, err
		}

		// Execute the queries
		_, err = sqlFile.Exec(d.Connection.DB)
		if err != nil {
			return nil, err
		}

	default:
		return nil, errors.Errorf("ExecuteSQLContent: unsupported driver %q", driverName)
	}
	log.Log.Info("SQL content executed successfully!")
	return r, nil
}

func (d *DXDatabase) ExecuteCreateScripts() (rs []sql.Result, err error) {
	err = d.EnsureConnection()
	if err != nil {
		return nil, err
	}

	rs = []sql.Result{}
	for k, v := range d.CreateScriptFiles {
		r, err := d.ExecuteFile(v)
		if err != nil {
			log.Log.Errorf(err, "Error executing file %d:'%s' (%s)", k, v, err.Error())
			var sqlErr mssql.Error
			if errors.As(err, &sqlErr) {
				log.Log.Errorf(err, "SQL Server Error Number: %d, State: %d, Message: %s",
					sqlErr.Number, sqlErr.State, sqlErr.Message)
			}
			return rs, err
		}
		log.Log.Infof("Executing file %d:'%s'... done", k+1, v)
		rs = append(rs, r)
	}
	return rs, nil
}

// SQLContentProvider is a function type that returns SQL content for a given path key
type SQLContentProvider func(path string) (string, error)

// ExecuteCreateScriptsFromEmbedded executes create scripts using embedded content provider
// The contentProvider function should return SQL content for each path key in CreateScriptFiles
func (d *DXDatabase) ExecuteCreateScriptsFromEmbedded(contentProvider SQLContentProvider) (rs []sql.Result, err error) {
	err = d.EnsureConnection()
	if err != nil {
		return nil, err
	}

	rs = []sql.Result{}
	for k, v := range d.CreateScriptFiles {
		content, err := contentProvider(v)
		if err != nil {
			log.Log.Errorf(err, "Error getting embedded content for %d:'%s' (%s)", k, v, err.Error())
			return rs, err
		}

		r, err := d.ExecuteSQLContent(content)
		if err != nil {
			log.Log.Errorf(err, "Error executing embedded script %d:'%s' (%s)", k, v, err.Error())
			var sqlErr mssql.Error
			if errors.As(err, &sqlErr) {
				log.Log.Errorf(err, "SQL Server Error Number: %d, State: %d, Message: %s",
					sqlErr.Number, sqlErr.State, sqlErr.Message)
			}
			return rs, err
		}
		log.Log.Infof("Executing embedded script %d:'%s'... done", k+1, v)
		rs = append(rs, r)
	}
	return rs, nil
}

func (d *DXDatabase) Tx(ctx context.Context, log *log.DXLog, isolationLevel sql.IsolationLevel, callback DXDatabaseTxCallback) (err error) {
	err = d.EnsureConnection()
	if err != nil {
		return err
	}

	driverName := base.NormalizeDriverName(d.Connection.DriverName())
	switch driverName {
	case "oracle":
		tx, err := d.TransactionBegin(ctx, isolationLevel)
		if err != nil {
			return err
		}
		// A panic in the callback unwinds straight past the rollback below, and
		// nothing else releases the transaction: database/sql has no finalizer
		// for one, and its only automatic rollback waits on the context, which
		// for the context.Background() callers never fires. The connection and
		// any FOR UPDATE locks it holds would be gone for the life of the
		// process. Roll back, then re-panic so the recover points above still
		// see what they saw before.
		defer func() {
			if r := recover(); r != nil {
				// A panic after a successful commit makes Rollback return
				// ErrTxDone, which is not worth an error line.
				if errTx := tx.Rollback(); errTx != nil && errTx != sql.ErrTxDone {
					log.Errorf(errTx, "SHOULD_NOT_HAPPEN:ERROR_IN_ROLLBACK_ON_PANIC(%v)", errTx.Error())
				}
				panic(r)
			}
		}()
		err = callback(tx)
		if err != nil {
			log.Errorf(err, "TX_ERROR_IN_CALLBACK: %+v", err)
			errTx := tx.Rollback()
			if errTx != nil {
				log.Errorf(errTx, "SHOULD_NOT_HAPPEN:ERROR_IN_ROLLBACK(%v)", errTx.Error())
			}
			return err
		}
		err = tx.Commit()
		if err != nil {
			log.Errorf(err, "TX_ERROR_IN_COMMIT:Details:%+v", err)
			errTx := tx.Rollback()
			if errTx != nil {
				log.Errorf(err, "ErrorInCommitRollback:Details:%+v", errTx)
			}
			return err
		}

		return nil
	default:
	}

	tx, err := d.Connection.BeginTxx(ctx, &sql.TxOptions{
		Isolation: isolationLevel,
		ReadOnly:  false,
	})
	if err != nil {
		return errors.Wrap(err, "TX_ERROR_BEGIN_TRANSACTION")
	}
	dtx := &DXDatabaseTx{
		Tx:       tx,
		Database: d,
		Log:      log,
		Ctx:      ctx,
	}
	// See the note in the oracle branch: without this a panic leaves the
	// transaction open for the life of the process.
	defer func() {
		if r := recover(); r != nil {
			if errTx := tx.Rollback(); errTx != nil && errTx != sql.ErrTxDone {
				log.Errorf(errTx, "SHOULD_NOT_HAPPEN:ERROR_IN_ROLLBACK_ON_PANIC(%v)", errTx.Error())
			}
			panic(r)
		}
	}()
	err = callback(dtx)
	if err != nil {
		log.Errorf(err, "TX_ERROR_IN_CALLBACK: (%v)", err.Error())
		errTx := tx.Rollback()
		if errTx != nil {
			log.Errorf(err, "SHOULD_NOT_HAPPEN:ERROR_IN_ROLLBACK(%v)", errTx.Error())
		}
		return err
	}
	err = dtx.Tx.Commit()
	if err != nil {
		log.Errorf(err, "TX_ERROR_IN_COMMIT:Details:%+v", err)
		errTx := tx.Rollback()
		if errTx != nil {
			log.Errorf(err, "ErrorInCommitRollback:Details:%+v", errTx)
		}
		return errors.Wrap(err, "TX_ERROR_IN_COMMIT")
	}

	return nil
}

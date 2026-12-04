package databases

import (
	"sort"
	"sync"

	dxlibv3Configuration "github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
)

type DXDatabaseManager struct {
	// mu guards Databases. GetOrCreate is reached from request goroutines --
	// the first request for a tenant after a restart takes the create branch
	// while other requests are reading -- and a concurrent map read and write
	// is a fatal error in Go that no recover can catch.
	mu        sync.RWMutex // also guards Scripts
	Databases map[string]*DXDatabase
	Scripts   map[string]*DXDatabaseScript
}

func (dm *DXDatabaseManager) NewDatabase(nameId string, isConnectAtStart, mustBeConnected bool) *DXDatabase {
	if existing := dm.Get(nameId); existing != nil {
		return existing
	}
	dbSemaphore := make(chan struct{}, 10)

	d := DXDatabase{
		NameId:               nameId,
		IsConfigured:         false,
		IsConnectAtStart:     isConnectAtStart,
		MustConnected:        mustBeConnected,
		Connected:            false,
		ConcurrencySemaphore: dbSemaphore,
	}
	dm.mu.Lock()
	defer dm.mu.Unlock()
	// Checked again under the write lock: two goroutines can both miss the
	// read above, and the loser must not replace a handle the winner has
	// already handed out and possibly connected.
	if existing, exists := dm.Databases[nameId]; exists {
		return existing
	}
	dm.Databases[nameId] = &d
	return &d
}

func (dm *DXDatabaseManager) LoadFromConfiguration(configurationNameId string) (err error) {
	configuration, ok := dxlibv3Configuration.Manager.Configurations[configurationNameId]
	if !ok || configuration == nil || configuration.Data == nil {
		return log.Log.ErrorAndCreateErrorf("database configuration %q is not loaded", configurationNameId)
	}
	isConnectAtStart := false
	mustConnected := false
	for k, v := range *configuration.Data {
		d, ok := v.(utils.JSON)
		if !ok {
			err := log.Log.ErrorAndCreateErrorf("Cannot read %s as JSON", k)
			return err
		}
		isConnectAtStart, ok = d["is_connect_at_start"].(bool)
		if !ok {
			isConnectAtStart = false
		}
		mustConnected, ok = d["must_connected"].(bool)
		if !ok {
			mustConnected = false
		}
		databaseObject := dm.NewDatabase(k, isConnectAtStart, mustConnected)
		err = databaseObject.ApplyFromConfiguration()
		if err != nil {
			return err
		}
	}
	return nil
}

func (dm *DXDatabaseManager) ConnectAllAtStart() (err error) {
	databases := dm.Snapshot()
	if len(databases) > 0 {
		log.Log.Info("Connecting to Database Manager... start")
		for _, v := range databases {
			err := v.ApplyFromConfiguration()
			if err != nil {
				return log.Log.ErrorAndCreateErrorf("cannot configure database %s to connect: %v", v.NameId, err)
			}
			if v.IsConnectAtStart {
				err = v.Connect()
				if err != nil {
					return err
				}
			}
		}
		log.Log.Info("Connecting to Database Manager... done")
	}
	return err
}

func (dm *DXDatabaseManager) ConnectAll(configurationNameId string) (err error) {
	for _, v := range dm.Snapshot() {
		err := v.ApplyFromConfiguration()
		if err != nil {
			return log.Log.ErrorAndCreateErrorf("cannot configure database %s to connect: %v", v.NameId, err)
		}
		err = v.Connect()
		if err != nil {
			return err
		}
	}
	return err
}

func (dm *DXDatabaseManager) DisconnectAll() (err error) {
	for _, v := range dm.Snapshot() {
		err = v.Disconnect()
		if err != nil {
			return err
		}
	}
	return err
}

// Get returns an already-registered database, or nil. Unlike GetOrCreate it
// registers nothing, which is what a caller wants when a missing entry means
// "not configured yet" rather than "make me one".
func (dm *DXDatabaseManager) Get(nameId string) *DXDatabase {
	dm.mu.RLock()
	defer dm.mu.RUnlock()
	return dm.Databases[nameId]
}

// Set registers d under nameId, replacing any handle already there. It is the
// locked way to add a database the caller built and configured itself.
func (dm *DXDatabaseManager) Set(nameId string, d *DXDatabase) {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	dm.Databases[nameId] = d
}

// Names returns the registered names, sorted.
func (dm *DXDatabaseManager) Names() []string {
	dm.mu.RLock()
	defer dm.mu.RUnlock()
	names := make([]string, 0, len(dm.Databases))
	for nameId := range dm.Databases {
		names = append(names, nameId)
	}
	sort.Strings(names)
	return names
}

// Snapshot returns a copy of the registry, safe to range while other
// goroutines register databases. Ranging dm.Databases directly is not: a
// concurrent map read and write is a fatal error.
func (dm *DXDatabaseManager) Snapshot() map[string]*DXDatabase {
	dm.mu.RLock()
	defer dm.mu.RUnlock()
	snapshot := make(map[string]*DXDatabase, len(dm.Databases))
	for nameId, d := range dm.Databases {
		snapshot[nameId] = d
	}
	return snapshot
}

// GetOrCreate gets an existing databases or creates a new one with default settings
func (dm *DXDatabaseManager) GetOrCreate(nameId string) *DXDatabase {
	dm.mu.RLock()
	d, exists := dm.Databases[nameId]
	dm.mu.RUnlock()
	if exists {
		return d
	}
	return dm.NewDatabase(nameId, false, false)
}

func (dm *DXDatabaseManager) NewDatabaseScript(nameId string, files []string) *DXDatabaseScript {
	ds := DXDatabaseScript{
		Owner:  dm,
		NameId: nameId,
		Files:  files,
	}
	dm.mu.Lock()
	defer dm.mu.Unlock()
	dm.Scripts[nameId] = &ds
	return &ds
}

var Manager DXDatabaseManager

func init() {
	Manager = DXDatabaseManager{
		Databases: map[string]*DXDatabase{},
		Scripts:   map[string]*DXDatabaseScript{},
	}
}

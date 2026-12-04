package models

import "github.com/donnyhardyanto/dxlib/base"

// ============================================================================
// ModelDBEntity Type Constants
// ============================================================================

type ModelDBEntityType int

const (
	ModelDBEntityTypeTable ModelDBEntityType = iota
	ModelDBEntityTypeView
	ModelDBEntityTypeMaterializedView
	ModelDBEntityTypeFunction
	ModelDBEntityTypeIndex
	ModelDBEntityTypeTrigger
)

// ============================================================================
// ModelDBEntity - Base struct for all databases entities (tables, views)
// ============================================================================

type ModelDBEntity struct {
	Name   string
	Type   ModelDBEntityType
	Order  int
	Schema *ModelDBSchema
}

// FullName returns the entity name with schema prefix
func (t *ModelDBEntity) FullName() string {
	if t.Schema != nil && t.Schema.Name != "" {
		return t.Schema.Name + "." + t.Name
	}
	return t.Name
}

// referenceName is the name a view or materialized view gives an entity it
// joins or takes a column from. A table is named as CREATE TABLE made it
// (ModelDBTable.referenceName: the suffix, the physical name and, on MariaDB,
// the single identifier `schema.table`; BUG-126). Any other entity, a view
// for one, keeps FullName.
func (t *ModelDBEntity) referenceName(dbType base.DXDatabaseType) string {
	if t.Type == ModelDBEntityTypeTable && t.Schema != nil {
		var byName *ModelDBTable
		for _, table := range t.Schema.Tables {
			if &table.ModelDBEntity == t {
				return table.referenceName(dbType)
			}
			if byName == nil && table.Name == t.Name {
				byName = table
			}
		}
		if byName != nil {
			return byName.referenceName(dbType)
		}
	}
	return t.FullName()
}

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

// schemaObjectName is the name DDL writes for a view or materialized view
// called name in schema. MariaDB has no schema layer: a schema's view is the
// single identifier `schema.name` in the current database, as its tables are
// (qualifiedTableName; BUG-126, BUG-136). Written unquoted, schema.name would
// be view "name" of database "schema", which does not exist. Elsewhere, and
// for a name without a schema, it is schema.name as before.
func schemaObjectName(dbType base.DXDatabaseType, schema *ModelDBSchema, name string) string {
	if schema == nil || schema.Name == "" {
		return name
	}
	if dbType == base.DXDatabaseTypeMariaDB {
		return qualifiedTableName(dbType, schema.Name, name)
	}
	return schema.Name + "." + name
}

// referenceName is the name a view or materialized view gives an entity it
// joins or takes a column from. A table is named as CREATE TABLE made it
// (ModelDBTable.referenceName: the suffix, the physical name and, on MariaDB,
// the single identifier `schema.table`; BUG-126). Any other entity, a view
// for one, is named as CREATE VIEW made it (schemaObjectName; BUG-136).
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
	return schemaObjectName(dbType, t.Schema, t.Name)
}

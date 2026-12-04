package api

import (
	"strings"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/errors"
)

// Parameters under these names hold a search filter or a sort order, not the
// values of a row, so a built-in security field may be named inside them: a
// list endpoint filters on is_deleted or sorts on created_at.
var builtInSecurityFieldExemptParents = []string{"filter_key_values", "order_by"}

// checkBuiltInSecurityParameters refuses an endpoint that declares one of
// base.BuiltInSecurityFields as a parameter, at any depth, top-level, a
// child in Children or a parameter linked to its parent by Parent, except
// inside a filter or sort parameter. The table writes drop such a value anyway;
// refusing it at registration stops the service before it runs, so the
// developer sees the mistake instead of a request being able to try it.
func checkBuiltInSecurityParameters(ep *DXAPIEndPoint) error {
	if ep == nil {
		return nil
	}
	for i := range ep.Parameters {
		p := &ep.Parameters[i]
		prefix, exempt := builtInSecurityParentPath(p.Parent)
		if exempt {
			continue
		}
		if err := checkBuiltInSecurityParameter(ep, p, prefix); err != nil {
			return err
		}
	}
	return nil
}

func checkBuiltInSecurityParameter(ep *DXAPIEndPoint, p *DXAPIEndPointParameter, prefix string) error {
	path := p.NameId
	if prefix != "" {
		path = prefix + "." + p.NameId
	}
	if isBuiltInSecurityExemptParent(p.NameId) {
		return nil
	}
	if base.IsBuiltInSecurityField(p.NameId) {
		return builtInSecurityParameterError(ep, path)
	}
	for i := range p.Children {
		if err := checkBuiltInSecurityParameter(ep, &p.Children[i], path); err != nil {
			return err
		}
	}
	return nil
}

// builtInSecurityParentPath is the dotted path of a parameter's ancestors
// linked by Parent, outermost first, and whether one of them is a filter or
// sort parameter.
func builtInSecurityParentPath(parent *DXAPIEndPointParameter) (string, bool) {
	var names []string
	for q, depth := parent, 0; q != nil && depth < 64; q, depth = q.Parent, depth+1 {
		if isBuiltInSecurityExemptParent(q.NameId) {
			return "", true
		}
		names = append([]string{q.NameId}, names...)
	}
	return strings.Join(names, "."), false
}

func isBuiltInSecurityExemptParent(name string) bool {
	for _, n := range builtInSecurityFieldExemptParents {
		if strings.EqualFold(name, n) {
			return true
		}
	}
	return false
}

func builtInSecurityParameterError(ep *DXAPIEndPoint, path string) error {
	return errors.Errorf("BUILT_IN_SECURITY_FIELD_DECLARED_AS_PARAMETER:ENDPOINT=%s %s:PARAMETER=%s:"+
		"the library writes this field itself on every table write, so no request may set it; "+
		"remove the parameter (built-in security fields: %s)",
		ep.Method, ep.Uri, path, strings.Join(base.BuiltInSecurityFields, ", "))
}

// checkBuiltInSecurityParametersOfAll runs checkBuiltInSecurityParameters over
// every registered endpoint, for StartAndWait: an endpoint appended to
// EndPoints directly, or given a parameter after NewEndPoint, is caught before
// the server listens.
func (a *DXAPI) checkBuiltInSecurityParametersOfAll() error {
	for i := range a.EndPoints {
		if err := checkBuiltInSecurityParameters(&a.EndPoints[i]); err != nil {
			return err
		}
	}
	return nil
}

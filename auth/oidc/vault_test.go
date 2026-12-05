package oidc_test

import (
	"github.com/donnyhardyanto/dxlib/auth/oidc"
	"github.com/donnyhardyanto/dxlib/vault"
)

// The vault client is a SecretSource, so Config.Secrets can be the vault.
var _ oidc.SecretSource = (*vault.DXHashicorpVault)(nil)

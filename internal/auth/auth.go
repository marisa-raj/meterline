// Package auth maps API keys to tenants.
package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"strings"
)

type entry struct {
	keyHash [32]byte
	tenant  string
}

// Authenticator resolves a bearer token to a tenant id.
type Authenticator struct {
	entries []entry
}

// Parse builds an Authenticator from "key1:tenantA,key2:tenantB".
func Parse(spec string) (*Authenticator, error) {
	a := &Authenticator{}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		key, tenant, ok := strings.Cut(part, ":")
		if !ok || len(key) < 8 || tenant == "" {
			return nil, fmt.Errorf("invalid key entry: want key:tenant with key of at least 8 characters")
		}
		a.entries = append(a.entries, entry{keyHash: sha256.Sum256([]byte(key)), tenant: tenant})
	}
	if len(a.entries) == 0 {
		return nil, errors.New("no API keys configured")
	}
	return a, nil
}

// Tenant returns the tenant for a key. It compares hashes in constant time and
// always scans every entry, so timing does not reveal which keys exist.
func (a *Authenticator) Tenant(key string) (string, bool) {
	h := sha256.Sum256([]byte(key))
	tenant, found := "", 0
	for _, e := range a.entries {
		match := subtle.ConstantTimeCompare(h[:], e.keyHash[:])
		if match == 1 {
			tenant = e.tenant
		}
		found |= match
	}
	return tenant, found == 1
}

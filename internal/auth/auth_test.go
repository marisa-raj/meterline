package auth

import "testing"

func TestTenantLookup(t *testing.T) {
	a, err := Parse("key-aaaaaaaa:tenant-a, key-bbbbbbbb:tenant-b")
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := a.Tenant("key-bbbbbbbb"); !ok || got != "tenant-b" {
		t.Fatalf("got %q, %v", got, ok)
	}
	if _, ok := a.Tenant("wrong-key-xx"); ok {
		t.Fatal("unknown key accepted")
	}
	if _, ok := a.Tenant(""); ok {
		t.Fatal("empty key accepted")
	}
}

func TestParseRejectsBadConfig(t *testing.T) {
	for _, spec := range []string{"", "short:t", "nokeycolon", "key-aaaaaaaa:"} {
		if _, err := Parse(spec); err == nil {
			t.Errorf("Parse(%q) should fail", spec)
		}
	}
}

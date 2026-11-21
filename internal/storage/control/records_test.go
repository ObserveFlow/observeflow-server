package control

import (
	"strings"
	"testing"
)

func TestSlugify(t *testing.T) {
	tests := map[string]string{
		"Acme Corp":               "acme-corp",
		"  Booking  Platform ":    "booking-platform",
		"api_v2.internal":         "api-v2-internal",
		"Déjà Vu!":                "d-j-vu",
		"---":                     "",
		"":                        "",
		strings.Repeat("ab ", 40): strings.TrimRight(strings.Repeat("ab-", 20), "-"),
	}
	for in, want := range tests {
		if got := Slugify(in); got != want {
			t.Errorf("Slugify(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestRoleAtLeast(t *testing.T) {
	if !RoleOwner.AtLeast(RoleAdmin) || RoleViewer.AtLeast(RoleMember) || Role("boss").AtLeast(RoleViewer) {
		t.Error("role ordering is wrong")
	}
}

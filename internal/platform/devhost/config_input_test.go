package devhost

import (
	"errors"
	"testing"
)

func TestInputRejectsDuplicateTrustedSelections(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"fixture-override", []string{"--fixture", "/synthetic/reviewed.json", "--fixture=/synthetic/other.json"}},
		{"fixture-repeat", []string{"--fixture", "/synthetic/reviewed.json", "--fixture", "/synthetic/reviewed.json"}},
		{"bind-override", []string{"--fixture=/synthetic/reviewed.json", "--bind", "127.0.0.1:8443", "--bind=[::1]:8444"}},
		{"bind-invalid-shadowed", []string{"--fixture", "/synthetic/reviewed.json", "--bind", "0.0.0.0:8443", "--bind", "127.0.0.1:8443"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr, file, err := input(tc.args)
			if !errors.Is(err, errUsage) || addr.IsValid() || file != "" {
				t.Fatalf("ambiguous configuration reached startup: %v", err)
			}
		})
	}
}

func TestInputAcceptsOneSelectionAndExplicitLoopbackDefault(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--fixture=/synthetic/one.json"}, "127.0.0.1:0"},
		{[]string{"--fixture", "/synthetic/one.json", "--bind=[::1]:8444"}, "[::1]:8444"},
	} {
		addr, file, err := input(tc.args)
		if err != nil || addr.String() != tc.want || file != "/synthetic/one.json" {
			t.Fatalf("unambiguous loopback configuration changed: %v", err)
		}
	}
}

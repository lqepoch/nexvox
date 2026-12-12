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
			options, err := input(tc.args)
			if !errors.Is(err, errUsage) || options.bind.IsValid() || options.fixturePath != "" || options.tlsCert != "" || options.tlsKey != "" {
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
		options, err := input(tc.args)
		if err != nil || options.bind.String() != tc.want || options.fixturePath != "/synthetic/one.json" ||
			options.tlsCert != "" || options.tlsKey != "" {
			t.Fatalf("unambiguous loopback configuration changed: %v", err)
		}
	}
}

func TestTLSInputRequiresOneCompleteExplicitPair(t *testing.T) {
	base := []string{"--fixture=/synthetic/one.json"}
	for _, bad := range [][]string{
		{"--tls-cert=/synthetic/cert.pem"},
		{"--tls-key=/synthetic/key.pem"},
		{"--tls-key=", "--tls-cert="},
		{"--tls-cert=/synthetic/one.pem", "--tls-cert=/synthetic/two.pem", "--tls-key=/synthetic/key.pem"},
		{"--tls-cert=/synthetic/one.pem", "--tls-key=/synthetic/key.pem", "--tls-key=/synthetic/key2.pem"},
	} {
		got, err := input(append(append([]string(nil), base...), bad...))
		if !errors.Is(err, errUsage) || got != (localOptions{}) {
			t.Fatal("partial or repeated TLS option reached startup")
		}
	}
	got, err := input(append(base, "--tls-cert=/synthetic/cert.pem", "--tls-key=/synthetic/key.pem"))
	if err != nil || got.tlsCert != "/synthetic/cert.pem" || got.tlsKey != "/synthetic/key.pem" {
		t.Fatal("the exact opt-in pair was not preserved")
	}
}

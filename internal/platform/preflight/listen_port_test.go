package preflight

import (
	"errors"
	"testing"
)

func TestListenerRejectsUnapprovedPortWithinApprovedNetwork(t *testing.T) {
	for _, address := range []string{"10.20.30.40:8444", "[fd00:20::12]:8444", "10.20.30.40:22"} {
		c, a := fixture(t)
		c.ListenAddress = address
		if err := Validate(c, a); !errors.Is(err, ErrListener) {
			t.Fatalf("port outside the reference edge binding was accepted: %v", err)
		}
	}
}

func TestListenerRequiresExplicitApprovedPort(t *testing.T) {
	for _, address := range []string{"10.20.30.40:9443", "[fd00:20::12]:9443"} {
		c, a := fixture(t)
		c.ListenAddress = address
		a.ListenerPort = 9443
		if err := Validate(c, a); err != nil {
			t.Fatalf("selected explicit port and approved private network failed: %v", err)
		}
		a.ListenerPort = 0
		if err := Validate(c, a); !errors.Is(err, ErrListener) {
			t.Fatalf("missing port approval was accepted: %v", err)
		}
	}
}

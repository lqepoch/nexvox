package identity

import "testing"

func TestProtectedSessionsOwnsOnlyReferencesItIssued(t *testing.T) {
	issuer, other := &ProtectedSessions{}, &ProtectedSessions{}
	ref := SessionReference{owner: issuer}
	if !issuer.OwnsReference(ref) || other.OwnsReference(ref) || issuer.OwnsReference(SessionReference{}) || (*ProtectedSessions)(nil).OwnsReference(ref) {
		t.Fatal("session provenance accepted a missing or different issuer")
	}
}

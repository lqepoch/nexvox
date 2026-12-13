package identity

import (
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
)

func TestWorkloadBindingRequiresDistinctClientExactSubjectAndScope(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	scope, _ := channel.NewWorldScope(tenant, world)
	id, _ := message.ParseID("event-service")
	cfg := CognitoWorkloadConfig{
		Cognito:        cognito.Config{Issuer: "https://example.invalid", ClientID: "workload-client", RequiredScopes: []string{"control/manage"}},
		PlayerClientID: "player-client", Service: id, Scope: scope,
	}
	a, ok := workloadAuthConfig(cfg)
	if !ok {
		t.Fatal("dedicated client configuration did not resolve")
	}
	b, err := a.Resolver.ResolveBinding(t.Context(), IssuerSubject{Issuer: cfg.Cognito.Issuer, Subject: cfg.Cognito.ClientID})
	if err != nil || b.Tenant != tenant || b.User.id != id || !b.ValidUntil.After(b.ObservedAt) {
		t.Fatal("exact workload client was not bound to its configured service")
	}
	if _, err := a.Resolver.ResolveBinding(t.Context(), IssuerSubject{Issuer: cfg.Cognito.Issuer, Subject: cfg.PlayerClientID}); !errors.Is(err, ErrNoBinding) {
		t.Fatal("player identity crossed into workload authority")
	}
	if _, err := a.Resolver.ResolveBinding(t.Context(), IssuerSubject{Issuer: "https://other.invalid", Subject: cfg.Cognito.ClientID}); !errors.Is(err, ErrNoBinding) {
		t.Fatal("workload accepted a different issuer")
	}
	cfg.PlayerClientID = cfg.Cognito.ClientID
	if _, ok := workloadAuthConfig(cfg); ok {
		t.Fatal("workload could use the player app client")
	}

	now := time.Now()
	proof := WorkloadEvidence{scope: scope, service: id, until: now.Add(time.Second)}
	foreignWorld, _ := channel.ParseWorldID("other")
	foreign, _ := channel.NewWorldScope(tenant, foreignWorld)
	if _, _, ok := proof.EvidenceFor(foreign, now); ok {
		t.Fatal("workload evidence crossed world scope")
	}
	if _, _, ok := proof.EvidenceFor(scope, proof.until); ok {
		t.Fatal("workload evidence accepted at its exclusive deadline")
	}
	if got, _, ok := proof.EvidenceFor(scope, now); !ok || got != id {
		t.Fatal("current evidence was not scoped to the service")
	}
}

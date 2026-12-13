package protectedchat

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type noIOPorts struct {
	identity.CognitoAccount
	SessionStore
	send.ProtectedAppender
}

func config(t *testing.T) Config {
	t.Helper()
	tenant, te := channel.ParseTenantID("fixture-tenant")
	issuer, ie := message.ParseID("fixture-issuer")
	audience, ae := message.ParseID("fixture-audience")
	if te != nil || ie != nil || ae != nil {
		t.Fatal("invalid test identities")
	}
	return Config{
		Accounts: noIOPorts{}, Store: noIOPorts{},
		Session: identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: time.Minute, Timeout: time.Second},
		Subscribe: func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error {
			return nil
		},
	}
}

func TestProtectedApplicationRejectsIncompleteOwnerGraph(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Config)
	}{
		{"missing account provider", func(c *Config) { c.Accounts = nil }},
		{"typed nil account provider", func(c *Config) { c.Accounts = (*noIOPorts)(nil) }},
		{"missing session authority", func(c *Config) { c.Store = nil }},
		{"typed nil session authority", func(c *Config) { c.Store = (*noIOPorts)(nil) }},
		{"missing subscription policy", func(c *Config) { c.Subscribe = nil }},
		{"invalid session scope", func(c *Config) { c.Session = identity.SessionConfig{} }},
		{"incomplete opted-in send", func(c *Config) { c.WorldSend = &WorldSendConfig{} }},
		{"typed nil send owner", func(c *Config) { c.WorldSend = &WorldSendConfig{Append: (*noIOPorts)(nil)} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config(t)
			tc.change(&cfg)
			if graph, err := New(cfg); err == nil || graph != nil {
				t.Fatal("incomplete configuration exposed an application")
			}
		})
	}
}

func TestProtectedApplicationKeepsSubscriptionAndSendIndependent(t *testing.T) {
	cfg := config(t)
	calls := 0
	cfg.Subscribe = func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error {
		calls++
		return nil
	}
	app, err := New(cfg)
	if err != nil || app.WorldSendEnabled() {
		t.Fatalf("unexpected subscription-only assembly: %v", err)
	}
	if err := app.AuthorizeSubscription(t.Context(), identity.ProtectedActor{}, channel.WorldChannelKey{}); err != nil || calls != 1 {
		t.Fatalf("subscription policy was not consulted independently: %v", err)
	}
	if _, err := app.Send(t.Context(), identity.SessionReference{}, send.Command{}); !errors.Is(err, send.ErrDenied) {
		t.Fatalf("subscription authorization enabled a send: %v", err)
	}
	cfg.WorldSend = &WorldSendConfig{
		Authorize: func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error {
			t.Error("an unsealed reference reached send policy")
			return nil
		},
		Append: noIOPorts{},
		Settings: send.Config{
			Timeout: time.Second, Now: time.Now,
			NewID: func(context.Context) (message.ID, error) { return message.ParseID("fixture-message") },
		},
	}
	app, err = New(cfg)
	if err != nil || !app.WorldSendEnabled() {
		t.Fatalf("transactional send assembly unavailable: %v", err)
	}
	if _, err := app.Send(t.Context(), identity.SessionReference{}, send.Command{}); !errors.Is(err, send.ErrDenied) {
		t.Fatalf("unsealed send reference was not rejected: %v", err)
	}
	if calls != 1 {
		t.Fatal("send unexpectedly evaluated subscription policy")
	}
}

//go:build linux && amd64

package valkey_test

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/session"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
)

type ownedLoopbackGeneration struct{}

func (ownedLoopbackGeneration) CurrentGeneration(context.Context, sessionregistry.Principal) (session.Generation, error) {
	return 1, nil
}

func TestOwnedProtectedValkeyProfileRequiresExclusiveTLSAndCredentials(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f, tlsConfig, address := startOwnedStandaloneTLSValkey(t, ctx)
	tlsConfig.MinVersion = tls.VersionTLS13
	var raw [24]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	password := hex.EncodeToString(raw[:])
	const username = "owned-protected-adapter"
	if reply, err := f.call(0, "ACL", "SETUSER", username, "on", ">"+password, "~*", "&*", "+@all"); err != nil || reply != "OK" {
		t.Fatal("could not configure the owned broker credential")
	}
	var authCalls atomic.Uint32
	grant := func(want string) func(upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
		return func(c upstream.RedisAuthCredentialsContext) (upstream.RedisAuthCredentials, error) {
			if c.Address == nil || c.Address.String() != address {
				return upstream.RedisAuthCredentials{}, errors.New("unowned credential destination")
			}
			authCalls.Add(1)
			return upstream.RedisAuthCredentials{Username: username, Password: want}, nil
		}
	}
	cfg := valkey.Config{Mode: valkey.Standalone, Endpoints: []string{address}, Namespace: "protected-world-owned-fixture", TLS: tlsConfig,
		ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond, AuthCredentials: grant(password)}
	for _, bad := range []func(*valkey.Config){
		func(c *valkey.Config) { c.Namespace = "ordinary-fixture" },
		func(c *valkey.Config) { c.Endpoints = []string{"public.example:1234"} },
		func(c *valkey.Config) { c.AllowInsecureLoopback = true },
		func(c *valkey.Config) { c.TLS = nil },
		func(c *valkey.Config) { c.TLS = c.TLS.Clone(); c.TLS.MinVersion = tls.VersionTLS12 },
		func(c *valkey.Config) { c.AuthCredentials = nil },
		func(c *valkey.Config) { c.TLS = c.TLS.Clone(); c.TLS.InsecureSkipVerify = true },
	} {
		invalid := cfg
		bad(&invalid)
		if p, err := valkey.NewProtectedLoopback(invalid); err == nil || p != nil {
			t.Fatal("protected broker accepted an incompatible profile")
		}
	}
	route := clusterTestRoute(t, "tenant-a", "protected-tls")
	audience, err := worldruntime.StartAudience(ctx, route, func(context.Context, channel.WorldChannelKey) (worldruntime.AudienceObservation, error) {
		return worldruntime.AudienceObservation{Revision: 1, Enabled: true, Started: time.Now()}, nil
	}, worldruntime.AudienceConfig{Refresh: 100 * time.Millisecond, Timeout: 200 * time.Millisecond, Lease: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	registry, err := sessionregistry.New(ownedLoopbackGeneration{}, sessionregistry.Config{
		GlobalLimit: 4, PerUserLimit: 2, ConcurrentNotify: 1, Timeout: time.Second, RetryDelay: time.Second, FreshnessLease: time.Second, Now: time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	makeConfig := func(p *valkey.ProtectedLoopback) adapter.Config {
		return adapter.Config{ProtectedWorld: &adapter.ProtectedWorldConfig{
			Audience: audience, LocalRegistry: registry, LocalBroker: p,
			Admit: func() (context.Context, func(), bool) { return ctx, func() {}, true },
			Bind: func(context.Context, string) (identity.SessionReference, error) {
				return identity.SessionReference{}, identity.ErrUnauthenticated
			},
			Authorize: func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error {
				return identity.ErrUnauthenticated
			},
		}}
	}
	broker, err := valkey.NewProtectedLoopback(cfg)
	if err != nil {
		t.Fatal(err)
	}
	badTrust := cfg
	badTrust.TLS = cfg.TLS.Clone()
	badTrust.TLS.RootCAs = x509.NewCertPool()
	badAuth := cfg
	badAuth.AuthCredentials = grant("owned-wrong-credential")
	emptyAuth := cfg
	emptyAuth.AuthCredentials = grant("")
	for _, denied := range []valkey.Config{badTrust, badAuth, emptyAuth} {
		invalid, err := valkey.NewProtectedLoopback(denied)
		if err != nil {
			t.Fatal("valid shape should fail at authentication, not shape validation", err)
		}
		if a, err := adapter.New(makeConfig(invalid)); err == nil || a != nil {
			t.Fatal("protected adapter fell back after a TLS/authentication failure")
		}
	}
	conflict := makeConfig(broker)
	conflict.AttachBroker = func(*upstream.Node) (func(), error) { t.Error("generic broker callback reached"); return nil, nil }
	if got, err := adapter.New(conflict); err == nil || got != nil {
		t.Fatal("protected adapter allowed a generic broker")
	}
	missingAudience := makeConfig(broker)
	missingAudience.ProtectedWorld.Audience = nil
	if got, err := adapter.New(missingAudience); err == nil || got != nil {
		t.Fatal("protected broker started without the route owner")
	}
	a, err := adapter.New(makeConfig(broker))
	if err != nil {
		t.Fatal("could not attach the real typed TLS broker", err)
	}
	t.Cleanup(func() {
		bounded, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if err := a.Shutdown(bounded); err != nil {
			t.Error(err)
		}
	})
	waitCluster(t, ctx, func() bool {
		clients, err := f.call(0, "CLIENT", "LIST")
		return err == nil && authCalls.Load() > 0 && strings.Contains(clients, " user="+username+" ")
	})
	if err := a.Publish(ctx, route, []byte(`"still-disabled"`)); err == nil {
		t.Fatal("typed protected broker enabled the production publisher")
	}
}

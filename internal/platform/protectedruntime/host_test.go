package protectedruntime

import (
	"context"
	"crypto/ecdsa"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type guardedListener struct {
	addr     net.Addr
	accepted bool
	closed   bool
}

func (l *guardedListener) Accept() (net.Conn, error) {
	l.accepted = true
	return nil, errors.New("unexpected listener activation")
}
func (l *guardedListener) Close() error   { l.closed = true; return nil }
func (l *guardedListener) Addr() net.Addr { return l.addr }

type neverAuthority struct {
	identity.CognitoAccount
	SessionStore
}

func TestProtectedRuntimeRequiresOneSealedSessionStore(t *testing.T) {
	field, ok := reflect.TypeFor[Config]().FieldByName("Sessions")
	if !ok || field.Type != reflect.TypeFor[SessionStore]() {
		t.Fatal("protected runtime does not require the combined session authority")
	}
	for _, partial := range []reflect.Type{
		reflect.TypeFor[identity.ProtectedSessionStore](),
		reflect.TypeFor[identity.SealedSessionStore](),
	} {
		if partial.AssignableTo(field.Type) {
			t.Fatal("a partial session authority can be configured")
		}
	}
}

func TestProtectedRuntimeRefusesIncompleteStartupAndClosesOwnedListener(t *testing.T) {
	tenant, _ := channel.ParseTenantID("fixture")
	issuer, _ := message.ParseID("local-fixture")
	audience, _ := message.ParseID("test-user")
	config := Config{
		Accounts: neverAuthority{}, Sessions: neverAuthority{},
		Session:     identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience, Lifetime: time.Minute, Timeout: time.Second},
		Certificate: tls.Certificate{Certificate: [][]byte{{1}}, PrivateKey: struct{}{}},
		Exchange:    time.Second, ReadHeader: time.Second, ReadRequest: time.Second, Write: time.Second, Idle: time.Second, Drain: time.Second,
		Authorize: func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error {
			t.Fatal("unexpected authorization")
			return nil
		},
	}
	if !validConfig(config) {
		t.Fatal("test requires a complete pre-certificate config")
	}
	withAdvertised := config
	withAdvertised.AdvertisedHTTPSPort = 443
	if validConfig(withAdvertised) {
		t.Fatal("an advertised port without named TLS must be refused")
	}
	withAdvertised.DirectTLSName = "wss.test"
	if !validConfig(withAdvertised) {
		t.Fatal("named TLS cannot configure its advertised port")
	}
	for _, tc := range []struct {
		name string
		addr *net.TCPAddr
		stop bool
		edit func(*Config)
	}{
		{"missing certificate", &net.TCPAddr{IP: net.IP{127, 0, 0, 1}, Port: 4321}, false, func(c *Config) { c.Certificate = tls.Certificate{} }},
		{"wildcard", &net.TCPAddr{IP: net.IP{0, 0, 0, 0}, Port: 4321}, false, func(*Config) {}},
		{"other loopback", &net.TCPAddr{IP: net.IP{127, 0, 0, 2}, Port: 4321}, false, func(*Config) {}},
		{"canceled", &net.TCPAddr{IP: net.IP{127, 0, 0, 1}, Port: 4321}, true, func(*Config) {}},
		{"typed nil account", &net.TCPAddr{IP: net.IP{127, 0, 0, 1}, Port: 4321}, false, func(c *Config) { c.Accounts = (*neverAuthority)(nil) }},
		{"typed nil store", &net.TCPAddr{IP: net.IP{127, 0, 0, 1}, Port: 4321}, false, func(c *Config) { c.Sessions = (*neverAuthority)(nil) }},
		{"typed nil signer", &net.TCPAddr{IP: net.IP{127, 0, 0, 1}, Port: 4321}, false, func(c *Config) { c.Certificate.PrivateKey = (*ecdsa.PrivateKey)(nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := config
			tc.edit(&settings)
			if len(tc.name) >= len("typed nil") && tc.name[:len("typed nil")] == "typed nil" && validConfig(settings) {
				t.Fatal("typed nil passed config validation")
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.stop {
				cancel()
			}
			listener := &guardedListener{addr: tc.addr}
			if h, err := Start(ctx, listener, settings); h != nil || err != ErrConfig || !listener.closed || listener.accepted {
				t.Fatal("incomplete protected startup exposed work or failed to close owned listener")
			}
		})
	}
}

func TestProtectedHTTPSRejectsForwardedPlainOrForeignIngress(t *testing.T) {
	addr := netip.MustParseAddrPort("127.0.0.1:4550")
	handler := localHTTPS(addr, "", 0, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	for _, tc := range []struct {
		name, peer, host, origin string
		isTLS, forwarded         bool
		allowed                  bool
	}{
		{"exact", "127.0.0.1:12000", addr.String(), "", true, false, true},
		{"same origin", "127.0.0.1:12000", addr.String(), "https://" + addr.String(), true, false, true},
		{"plaintext", "127.0.0.1:12000", addr.String(), "", false, false, false},
		{"wrong peer", "192.0.2.8:12000", addr.String(), "", true, false, false},
		{"wrong host", "127.0.0.1:12000", "other.invalid", "", true, false, false},
		{"wrong origin", "127.0.0.1:12000", addr.String(), "https://other.invalid", true, false, false},
		{"forwarded", "127.0.0.1:12000", addr.String(), "", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "http://"+tc.host+"/local", nil)
			r.RemoteAddr = tc.peer
			if tc.isTLS {
				r.TLS = &tls.ConnectionState{Version: tls.VersionTLS13}
			}
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			if tc.forwarded {
				r.Header.Set("X-Forwarded-For", "127.0.0.1")
			}
			handler.ServeHTTP(w, r)
			if tc.allowed && w.Code != http.StatusNoContent || !tc.allowed && (w.Code != http.StatusForbidden || w.Header().Get("Cache-Control") != "private, no-store") {
				t.Fatalf("unexpected status %d", w.Code)
			}
		})
	}
}

func TestProtectedHTTPSRejectsForwardingHeaderNamesRegardlessOfValue(t *testing.T) {
	addr := netip.MustParseAddrPort("127.0.0.1:4550")
	for _, header := range []string{"fOrWaRdEd", "x-fOrWaRdEd-fixture"} {
		t.Run(header, func(t *testing.T) {
			handler := localHTTPS(addr, "", 0, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Fatal("forwarded request reached protected routing")
			}))
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "https://"+addr.String()+"/local", nil)
			r.RemoteAddr = "127.0.0.1:12000"
			r.Header[header] = nil
			handler.ServeHTTP(w, r)
			if w.Code != http.StatusForbidden || w.Header().Get("Cache-Control") != "private, no-store" || w.Body.Len() != 0 {
				t.Fatal("forwarding header did not receive the identical protected rejection")
			}
		})
	}
}

func TestProtectedRuntimeRejectsTypedNilOwners(t *testing.T) {
	var listener *guardedListener
	var authority *neverAuthority
	var signer *ecdsa.PrivateKey
	if host, err := Start(t.Context(), listener, Config{}); host != nil || err != ErrConfig {
		t.Fatal("typed nil listener did not fail safely")
	}
	for _, owner := range []any{identity.CognitoAccount(authority), SessionStore(authority), signer} {
		if !absentOwner(owner) {
			t.Fatal("typed nil owner survived startup boundary")
		}
	}
	if validCertificate("127.0.0.1", tls.Certificate{PrivateKey: signer}, time.Now()) {
		t.Fatal("typed nil signer admitted")
	}
}

func TestDirectTLSNameRequiresCanonicalDNS(t *testing.T) {
	for _, value := range []string{"wss.test", "edge-1.chat.example"} {
		if !validDirectTLSName(value) {
			t.Fatalf("valid name rejected: %s", value)
		}
	}
	for _, value := range []string{"", "localhost", "127.0.0.1", "wss.TEST", "wss.test.", "*.test", "wss.test:443", "a..test", "-a.test", "é.test"} {
		if validDirectTLSName(value) {
			t.Fatalf("noncanonical name accepted: %s", value)
		}
	}
}

func TestDirectHTTPSAuthoritySeparatesAdvertisedAndBoundPort(t *testing.T) {
	for _, tc := range []struct {
		bound      string
		name       string
		advertised uint16
		want       string
	}{
		{"127.0.0.1:9443", "", 0, "127.0.0.1:9443"},
		{"[::1]:9443", "", 0, "[::1]:9443"},
		{"127.0.0.1:9443", "wss.test", 0, "wss.test:9443"},
		{"127.0.0.1:443", "wss.test", 0, "wss.test:443"},
		{"127.0.0.1:9443", "wss.test", 443, "wss.test"},
		{"127.0.0.1:9443", "wss.test", 8443, "wss.test:8443"},
	} {
		if got := directHTTPSAuthority(netip.MustParseAddrPort(tc.bound), tc.name, tc.advertised); got != tc.want {
			t.Fatalf("advertised authority = %s, want %s", got, tc.want)
		}
	}
}

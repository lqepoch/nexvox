package localfixture

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
)

func TestLocalEndpointGuards(t *testing.T) {
	for _, port := range []string{"", "0", "0080", "-1", "65536", "localhost:8000", "127.0.0.1:8000", "443/path"} {
		if _, _, err := Client(port); err == nil {
			t.Fatal("invalid port accepted")
		}
	}
	for _, endpoint := range []string{
		"http://127.0.0.1:8001/", "http://localhost:8000/", "http://169.254.169.254/",
		"https://127.0.0.1:8000/", "http://127.0.0.1:8000/path", "http://127.0.0.1:8000/?query",
		"http://user@127.0.0.1:8000/",
	} {
		request, err := http.NewRequest(http.MethodPost, endpoint, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := (guardedTransport{host: "127.0.0.1:8000"}).RoundTrip(request); err == nil {
			t.Fatal("unexpected endpoint accepted")
		}
	}
}

func TestAWSEmulatorOnlyAcceptsOneEmulatedCredentialProfile(t *testing.T) {
	valid := "[default]\naws_access_key_id = EMULATOR_TEST\naws_secret_access_key = synthetic\n"
	if creds, err := emulatorCredentials(valid); err != nil || creds.Source != "owned-emulator" {
		t.Fatal("valid ephemeral fixture credentials rejected")
	}
	for _, tc := range []struct{ name, data string }{
		{"empty", ""},
		{"wrong issuer", "[default]\naws_access_key_id = NONLOCAL\naws_secret_access_key = synthetic\n"},
		{"duplicate key", valid + "aws_access_key_id=EMULATOR_OTHER\n"},
		{"second profile", valid + "[production]\n"},
		{"session token", valid + "aws_session_token=extra\n"},
		{"no profile", "aws_access_key_id=EMULATOR_TEST\naws_secret_access_key=synthetic\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := emulatorCredentials(tc.data); err == nil {
				t.Fatal("unexpected credential shape accepted")
			}
		})
	}
}

func TestHostedCognitoRejectsAnUnauthorizedDestinationWithoutDialing(t *testing.T) {
	var dials atomic.Int64
	emulator := &AWSEmulator{
		host: "127.0.0.1:9297",
		transport: &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, errors.New("unexpected dial")
		}},
	}
	for _, tc := range []struct {
		method, endpoint string
		form             url.Values
	}{
		{http.MethodGet, "http://127.0.0.1:9297/oauth2/authorize", nil},
		{http.MethodGet, "https://fixture.invalid/oauth2/authorize", nil},
		{http.MethodGet, "https://127.0.0.1:9298/oauth2/authorize", nil},
		{http.MethodGet, "https://user@127.0.0.1:9297/oauth2/authorize", nil},
		{http.MethodGet, "https://127.0.0.1:9297/oauth2/authorize#fragment", nil},
		{http.MethodGet, "https://127.0.0.1:9297/oauth2%2fauthorize", nil},
		{http.MethodGet, "https://127.0.0.1:9297/oauth2/token", nil},
		{http.MethodPost, "https://127.0.0.1:9297/oauth2/authorize", url.Values{"fixture": {"value"}}},
		{http.MethodPost, "https://127.0.0.1:9297/login", nil},
	} {
		endpoint, err := url.Parse(tc.endpoint)
		if err != nil {
			t.Fatal(err)
		}
		if result, err := emulator.CognitoHostedRequest(t.Context(), tc.method, endpoint, tc.form); err == nil || result != nil {
			t.Fatal("unauthorized hosted request was not refused")
		}
	}
	if dials.Load() != 0 {
		t.Fatal("unauthorized hosted request reached the network dialer")
	}
}

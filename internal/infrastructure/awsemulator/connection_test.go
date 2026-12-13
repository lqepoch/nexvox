package awsemulator

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
)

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
	emulator := &Connection{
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
	for _, issuer := range []string{
		"https://cognito-idp.us-west-2.amazonaws.com/us-west-2_pool",
		"https://cognito-idp.us-east-1.amazonaws.com/us-east-1_pool/jwks",
		"https://127.0.0.1:9297/us-east-1_pool",
		"https://cognito-idp.us-east-1.amazonaws.com/us-east-1_pool?alternate",
	} {
		if keys, err := emulator.CognitoJWKS(t.Context(), issuer); err == nil || keys != nil {
			t.Fatal("an unpinned Cognito issuer reached key resolution")
		}
	}
	if dials.Load() != 0 {
		t.Fatal("unauthorized hosted request reached the network dialer")
	}
}

func TestSDKTransportRejectsAnyAlternateEndpointBeforeDial(t *testing.T) {
	var dials atomic.Int64
	raw := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New("unexpected dial")
	}}
	const exact = "127.0.0.1:9297"
	guard := guardedTransport{host: exact, transport: raw}
	for _, tc := range []struct{ method, url, host string }{
		{http.MethodPost, "http://" + exact + "/", ""},
		{http.MethodPost, "https://127.0.0.1:9298/", ""},
		{http.MethodPost, "https://localhost:9297/", ""},
		{http.MethodPost, "https://sts.amazonaws.com/", ""},
		{http.MethodPost, "https://" + exact + "/?dynamic", ""},
		{http.MethodPost, "https://" + exact + "/", "sts.amazonaws.com"},
		{http.MethodPost, "https://" + exact + "/other", ""},
		{http.MethodGet, "https://" + exact + "/", ""},
	} {
		req, err := http.NewRequest(tc.method, tc.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = tc.host
		if resp, err := guard.RoundTrip(req); err == nil || resp != nil {
			t.Fatal("an alternate SDK endpoint was not refused")
		}
	}
	if dials.Load() != 0 {
		t.Fatal("an alternate SDK endpoint reached the dialer")
	}
}

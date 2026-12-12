package valkey

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

func TestLocalValkeyOnlyShardInitializationFailureOffersDiagnostic(t *testing.T) {
	binary := os.Getenv("NEXVOX_VALKEY_SERVER")
	if binary == "" {
		t.Skip("run with the checksum-verified official local valkey-server")
	}
	addr, auth, _ := startSyntheticValkey(t, binary)
	const badPassword = "synthetic-wrong-loopback-password"
	const namespace = "nexvox-init-privacy-test"
	actual, err := auth(centrifuge.RedisAuthCredentialsContext{})
	if err != nil || actual.Password == "" || actual.Password == badPassword {
		t.Fatal("test requires a verified password-protected listener")
	}
	for _, tc := range []struct {
		name           string
		level          logging.Level
		wrong, invalid bool
		wantLog        bool
	}{
		{name: "correct credentials stay silent", level: logging.Full},
		{name: "wrong credentials emit a fixed Low event", level: logging.Low, wrong: true, wantLog: true},
		{name: "wrong credentials stay silent at Off", level: logging.Off, wrong: true},
		{name: "invalid configuration stays silent", level: logging.Full, invalid: true},
		{name: "same broker still attaches without a success signal", level: logging.Full},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sink bytes.Buffer
			logger, err := logging.New(logging.Config{Level: tc.level}, &sink)
			if err != nil {
				t.Fatal(err)
			}
			pump, err := logging.NewPump(logger, 4)
			if err != nil {
				t.Fatal(err)
			}
			drain := func() error {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				return pump.Shutdown(ctx)
			}
			t.Cleanup(func() { _ = drain() })
			node, err := centrifuge.New(centrifuge.Config{})
			if err != nil {
				t.Fatal(err)
			}
			cfg := Config{Mode: Standalone, Namespace: namespace, Endpoints: []string{addr}, AllowInsecureLoopback: true,
				ConnectTimeout: 500 * time.Millisecond, IOTimeout: 500 * time.Millisecond, AuthCredentials: auth, Diagnostics: pump}
			if tc.wrong {
				cfg.AuthCredentials = func(centrifuge.RedisAuthCredentialsContext) (centrifuge.RedisAuthCredentials, error) {
					return centrifuge.RedisAuthCredentials{Username: "default", Password: badPassword}, nil
				}
			}
			if tc.invalid {
				cfg.Mode = ""
			}
			release, err := Attach(node, cfg)
			if release != nil {
				defer release()
			}
			switch {
			case tc.wrong:
				if err != errConnect || release != nil {
					t.Fatal("actual authentication failure escaped or constructor did not fail")
				}
			case tc.invalid:
				if err != errInvalid || release != nil {
					t.Fatal("expected silent local validation refusal")
				}
			default:
				if err != nil || release == nil {
					t.Fatal("correct credentials did not attach to the same local broker")
				}
			}
			if err := drain(); err != nil {
				t.Fatal(err)
			}
			text := sink.String()
			for _, private := range []string{addr, badPassword, actual.Password, namespace, "WRONGPASS"} {
				if strings.Contains(text, private) {
					t.Fatal("private provider data reached diagnostics")
				}
			}
			if !tc.wantLog {
				if text != "" {
					t.Fatal("unexpected broker diagnostic")
				}
				return
			}
			var event struct {
				Time     time.Time `json:"time"`
				Module   string    `json:"component"`
				Severity string    `json:"severity"`
				Code     string    `json:"event"`
				Reason   string    `json:"reason"`
			}
			reader := json.NewDecoder(&sink)
			reader.DisallowUnknownFields()
			if err := reader.Decode(&event); err != nil || event.Time.IsZero() || event.Module != "broker" ||
				event.Code != "dependency_unavailable" || event.Reason != "dependency_failed" || event.Severity != "error" {
				t.Fatalf("unexpected diagnostic schema: %v", err)
			}
			if err := reader.Decode(new(any)); !errors.Is(err, io.EOF) {
				t.Fatal("initialization failure offered more than one diagnostic")
			}
		})
	}
}

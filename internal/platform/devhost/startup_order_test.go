//go:build linux || darwin

package devhost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestFormalFixtureRejectsInvalidInputBeforeListen(t *testing.T) {
	path, _ := writeFixture(t, false, false)
	var output bytes.Buffer
	calls := 0
	listen := func(context.Context, string, string) (net.Listener, error) {
		calls++
		return nil, errors.New("unexpected listen")
	}
	err := run(t.Context(), []string{"--fixture", path, "--bind", "127.0.0.1:0"}, &output, nil, listen)
	if !errors.Is(err, errFixture) || calls != 0 || output.Len() != 0 {
		t.Fatalf("invalid fixture reached listener or announced readiness: %v, calls=%d", err, calls)
	}
}

func TestFormalFixtureCompletesOwnedRoutePreparationBeforeListen(t *testing.T) {
	path, _ := writeFixture(t, true, true)
	_, second := writeFixture(t, true, true)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc fixtureJSON
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	doc.OwnBlocks = &ownBlocksFixtureJSON{PeerBearer: second, PeerID: "startup-test-peer"}
	raw, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	enabled := filepath.Join(t.TempDir(), "owned-routes.json")
	if err := os.WriteFile(enabled, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if cfg, err := loadFixture(enabled); err != nil || cfg.ownBlocks == nil {
		t.Fatalf("test requires a valid fixture and its actual moderation owner: %v", err)
	}
	var output bytes.Buffer
	calls := 0
	listen := func(_ context.Context, network, address string) (net.Listener, error) {
		calls++
		if network != "tcp4" || address != "127.0.0.1:0" {
			t.Fatalf("fixture selected another listener: %s %s", network, address)
		}
		return nil, errors.New("synthetic bind failure")
	}
	args := []string{"--fixture", enabled, "--bind", "127.0.0.1:0"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	// The already-validated fixture still must initialize its real owner.
	// 已经校验的测试配置仍须初始化其真实所有者。
	if err := run(ctx, args, &output, nil, listen); !errors.Is(err, errRuntime) || calls != 0 || output.Len() != 0 {
		t.Fatalf("canceled owner setup reached listener or announced readiness: %v, calls=%d", err, calls)
	}
	if err := run(t.Context(), args, &output, nil, listen); !errors.Is(err, errRuntime) || calls != 1 || output.Len() != 0 {
		t.Fatalf("prepared fixture did not attempt one owned bind or announced readiness: %v, calls=%d", err, calls)
	}
}

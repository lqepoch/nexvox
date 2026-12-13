package emulatorhost

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestProtectedEmulatorRejectsAmbiguousInput(t *testing.T) {
	fields := map[string]string{}
	for _, k := range strings.Fields("emulator_directory listen tenant world channel authority_table directory_table messages_table pool client_id scope stream_arn shard certificate_pem private_key_pem broker_endpoint broker_ca_pem broker_namespace broker_username broker_password") {
		fields[k] = "owned"
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	if parsed, err := readConfig(bytes.NewReader(payload)); err != nil || parsed.Tenant != "owned" {
		t.Fatal("complete explicitly shaped input was refused", err)
	}
	base := string(payload[:len(payload)-1])
	for name, doc := range map[string]string{
		"duplicate":    base + `,"tenant":"replacement"}`,
		"unknown":      base + `,"endpoint":"alternate"}`,
		"empty":        strings.ReplaceAll(string(payload), `"owned"`, `""`),
		"null":         strings.ReplaceAll(string(payload), `"owned"`, "null"),
		"extra-object": string(payload) + "{}",
		"oversize":     string(payload) + strings.Repeat(" ", maxConfigBytes),
	} {
		t.Run(name, func(t *testing.T) {
			if parsed, err := readConfig(strings.NewReader(doc)); !errors.Is(err, errConfig) || parsed != (config{}) {
				t.Fatal("ambiguous input produced a configuration")
			}
		})
	}
}

func TestProtectedEmulatorPrivateConfigIsExplicit(t *testing.T) {
	fields := map[string]string{}
	for _, k := range strings.Fields("emulator_directory listen tenant world channel authority_table directory_table messages_table pool client_id scope stream_arn shard certificate_pem private_key_pem broker_endpoint broker_ca_pem broker_namespace broker_username broker_password") {
		fields[k] = "owned"
	}
	base, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	if cfg, err := readConfig(bytes.NewReader(base)); err != nil || cfg.Private != nil {
		t.Fatal("omitting the private profile must keep it disabled", err)
	}
	const fixture = `{"mode":"fixed-pair-v1","authority_table":"nexvox-private-test-abc","messages_table":"nexvox-private-test-def","writer_id":"fixture-owner","writer_epoch":"1","first":{"account":"a","reference":"alice-ref","incarnation":"a-1"},"second":{"account":"b","reference":"bob-ref","incarnation":"b-1"}}`
	wrap := func(section string) string { return string(base[:len(base)-1]) + `,"private_test":` + section + "}" }
	if cfg, err := readConfig(strings.NewReader(wrap(fixture))); err != nil || cfg.Private == nil || cfg.Private.First.Reference != "alice-ref" {
		t.Fatal("explicit owned profile was not decoded", err)
	}
	gwrap := func(section string) string { return string(base[:len(base)-1]) + `,"group_test":` + section + "}" }
	const group = `{"mode":"single-ephemeral-v1","kind":"guild","channel":"owned-world-guild"}`
	if cfg, err := readConfig(strings.NewReader(gwrap(group))); err != nil || cfg.Group == nil || cfg.Group.Channel != "owned-world-guild" {
		t.Fatal("explicit owned group profile was not decoded", err)
	}
	const directory = `{"mode":"directory-pairs-v1","authority_table":"nexvox-private-test-abc","messages_table":"nexvox-private-test-def","writer_id":"fixture-owner","writer_epoch":"1"}`
	if cfg, err := readConfig(strings.NewReader(wrap(directory))); err != nil || cfg.Private == nil || cfg.Private.First != nil || cfg.Private.Mode != privateDirectoryPairs {
		t.Fatal("explicit directory private profile was not decoded", err)
	}
	for _, bad := range []string{
		gwrap("null"), gwrap(strings.Replace(group, "guild", "world", 1)), gwrap(strings.Replace(group, "single-ephemeral-v1", "production", 1)),
		gwrap(group + `,"group_test":` + group), gwrap(group[:len(group)-1] + `,"authority_table":"wrong"}`),
		wrap(directory[:len(directory)-1] + `,"first":null}`),
		wrap(directory[:len(directory)-1] + `,"second":{}}`),
		wrap(strings.Replace(fixture, "fixed-pair-v1", "directory-pairs-v1", 1)),
		wrap("null"), wrap("{}"), wrap(fixture + `,"private_test":` + fixture),
		wrap(strings.Replace(fixture, `"account":"a"`, `"account":"a","account":"spoof"`, 1)),
		wrap(strings.Replace(fixture, `"mode":"fixed-pair-v1"`, `"mode":"fixed-pair-v1","unknown":"x"`, 1)),
		wrap(strings.Replace(fixture, "nexvox-private-test-abc", "nexvox-private-test-def", 1)),
		wrap(strings.Replace(fixture, "nexvox-private-test-abc", "production", 1)),
	} {
		if cfg, err := readConfig(strings.NewReader(bad)); !errors.Is(err, errConfig) || cfg != (config{}) {
			t.Fatal("ambiguous, incomplete or non-test private namespace was not rejected")
		}
	}
}

func TestGatewayCannotAcquireDispatchOrFixtureCapabilities(t *testing.T) {
	fields := map[string]any{"world_role": servingGateway}
	for _, key := range strings.Fields("emulator_directory listen tenant world channel authority_table directory_table pool client_id scope certificate_pem private_key_pem broker_endpoint broker_ca_pem broker_namespace broker_username broker_password") {
		fields[key] = "owned"
	}
	read := func() (config, error) {
		t.Helper()
		data, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		return readConfig(bytes.NewReader(data))
	}
	if cfg, err := read(); err != nil || cfg.WorldRole != servingGateway || cfg.MessagesTable != "" || cfg.StreamARN != "" || cfg.Shard != "" {
		t.Fatal("explicit gateway did not remain subscription-only", err)
	}
	for key, value := range map[string]any{
		"messages_table": "message-table",
		"stream_arn":     "owned-stream",
		"shard":          "owned-shard",
		"group_test":     map[string]string{"mode": "single-ephemeral-v1", "kind": "guild", "channel": "test-channel"},
		"private_test":   map[string]string{"mode": "directory-pairs-v1", "authority_table": "nexvox-private-test-authority", "messages_table": "nexvox-private-test-messages", "writer_id": "owner", "writer_epoch": "1"},
	} {
		t.Run(key, func(t *testing.T) {
			fields[key] = value
			defer delete(fields, key)
			if cfg, err := read(); !errors.Is(err, errConfig) || cfg != (config{}) {
				t.Fatal("gateway accepted a forbidden capability")
			}
		})
	}
	delete(fields, "world_role")
	if cfg, err := read(); !errors.Is(err, errConfig) || cfg != (config{}) {
		t.Fatal("missing dispatch fields silently became a gateway")
	}
	fields["world_role"] = "unknown"
	if cfg, err := read(); !errors.Is(err, errConfig) || cfg != (config{}) {
		t.Fatal("unknown World role was accepted")
	}
}

func TestLeasedWriterRequiresAnExplicitSourceWithoutOtherFixtures(t *testing.T) {
	fields := map[string]any{"world_role": servingLeasedWriter}
	for _, key := range strings.Fields("emulator_directory listen tenant world channel authority_table directory_table messages_table pool client_id scope stream_arn shard certificate_pem private_key_pem broker_endpoint broker_ca_pem broker_namespace broker_username broker_password") {
		fields[key] = "owned"
	}
	read := func() (config, error) {
		t.Helper()
		data, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		return readConfig(bytes.NewReader(data))
	}
	if got, err := read(); err != nil || got.WorldRole != servingLeasedWriter {
		t.Fatalf("exact writer role rejected: %v", err)
	}
	for _, key := range []string{"stream_arn", "shard", "messages_table"} {
		delete(fields, key)
		if got, err := read(); !errors.Is(err, errConfig) || got != (config{}) {
			t.Fatalf("leased writer accepted missing %s", key)
		}
		fields[key] = "owned"
	}
	for key, value := range map[string]any{
		"group_test":   map[string]string{"mode": "single-ephemeral-v1", "kind": "guild", "channel": "owned-guild"},
		"private_test": map[string]string{"mode": "directory-pairs-v1", "authority_table": "nexvox-private-test-auth", "messages_table": "nexvox-private-test-msg", "writer_id": "owner", "writer_epoch": "1"},
	} {
		fields[key] = value
		if got, err := read(); !errors.Is(err, errConfig) || got != (config{}) {
			t.Fatalf("leased writer accepted mixed %s", key)
		}
		delete(fields, key)
	}
}

func TestOwnedDueWriterNeedsMessageTableButNoPhysicalSource(t *testing.T) {
	fields := map[string]any{"world_role": servingDueWriter}
	for _, key := range strings.Fields("emulator_directory listen tenant world channel authority_table directory_table messages_table pool client_id scope certificate_pem private_key_pem broker_endpoint broker_ca_pem broker_namespace broker_username broker_password") {
		fields[key] = "owned"
	}
	read := func() (config, error) {
		t.Helper()
		data, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		return readConfig(bytes.NewReader(data))
	}
	if got, err := read(); err != nil || got.WorldRole != servingDueWriter || got.StreamARN != "" || got.Shard != "" {
		t.Fatal("owned due writer was not accepted as an exclusive source", err)
	}
	for _, key := range []string{"stream_arn", "shard"} {
		fields[key] = "owned"
		if got, err := read(); !errors.Is(err, errConfig) || got != (config{}) {
			t.Fatalf("owned due writer accepted the physical source field %s", key)
		}
		delete(fields, key)
	}
	delete(fields, "messages_table")
	if got, err := read(); !errors.Is(err, errConfig) || got != (config{}) {
		t.Fatal("owned due writer accepted no message table")
	}
}

func TestOwnedSnapshotWriterRequiresExclusiveCanonicalCoverage(t *testing.T) {
	fields := map[string]any{"world_role": servingSnapshotWriter, "snapshot_from": "2026-12-13T13:00:00Z"}
	for _, key := range strings.Fields("emulator_directory listen tenant world channel authority_table directory_table messages_table pool client_id scope certificate_pem private_key_pem broker_endpoint broker_ca_pem broker_namespace broker_username broker_password") {
		fields[key] = "owned"
	}
	read := func() (config, error) {
		t.Helper()
		data, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		return readConfig(bytes.NewReader(data))
	}
	if got, err := read(); err != nil || got.WorldRole != servingSnapshotWriter || got.SnapshotFrom != fields["snapshot_from"] || got.SnapshotPositionSync != "" {
		t.Fatal("exact snapshot role without a stream was rejected", err)
	}
	for _, tc := range []struct {
		key   string
		value any
	}{
		{"world_role", servingDueWriter},
		{"stream_arn", "owned-stream"},
		{"shard", "owned-shard"},
		{"snapshot_from", nil},
		{"snapshot_from", "2026-12-13T13:00:00+00:00"},
		{"snapshot_from", "2026-12-13T13:00:00.000Z"},
		{"snapshot_from", "0001-01-01T00:00:00Z"},
		{"group_test", map[string]string{"mode": "single-ephemeral-v1", "kind": "guild", "channel": "owned-guild"}},
	} {
		old, existed := fields[tc.key]
		if tc.value == nil {
			delete(fields, tc.key)
		} else {
			fields[tc.key] = tc.value
		}
		if got, err := read(); !errors.Is(err, errConfig) || got != (config{}) {
			t.Fatalf("snapshot profile did not reject %s=%v", tc.key, tc.value)
		}
		if existed {
			fields[tc.key] = old
		} else {
			delete(fields, tc.key)
		}
	}
}

func TestOwnedSnapshotPositionIsAnExplicitPrivateOptIn(t *testing.T) {
	fields := map[string]any{"world_role": servingSnapshotWriter, "snapshot_from": "2026-12-13T13:00:00Z",
		"snapshot_position_sync": ownedSharedPosition}
	for _, key := range strings.Fields("emulator_directory listen tenant world channel authority_table directory_table messages_table pool client_id scope certificate_pem private_key_pem broker_endpoint broker_ca_pem broker_namespace broker_username broker_password") {
		fields[key] = "owned"
	}
	read := func() (config, error) {
		t.Helper()
		data, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		return readConfig(bytes.NewReader(data))
	}
	if cfg, err := read(); err != nil || cfg.SnapshotPositionSync != ownedSharedPosition {
		t.Fatal("the explicit owned snapshot opt-in was rejected", err)
	}
	for _, invalid := range []any{true, nil, "", "on", "managed"} {
		fields["snapshot_position_sync"] = invalid
		if cfg, err := read(); !errors.Is(err, errConfig) || cfg != (config{}) {
			t.Fatal("an ambiguous shared position opt-in was accepted")
		}
	}
	fields["snapshot_position_sync"] = ownedSharedPosition
	fields["world_role"] = servingDueWriter
	delete(fields, "snapshot_from")
	if cfg, err := read(); !errors.Is(err, errConfig) || cfg != (config{}) {
		t.Fatal("stock due writer inherited the owned position option")
	}
}

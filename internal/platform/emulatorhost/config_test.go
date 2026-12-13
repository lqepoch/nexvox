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

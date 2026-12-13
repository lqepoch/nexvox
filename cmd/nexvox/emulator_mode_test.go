package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestProtectedEmulatorDoesNotEnableOtherModesOrEchoInput(t *testing.T) {
	for _, tc := range []struct {
		args   []string
		status int
	}{
		{[]string{"--mode", "production"}, 2},
		{[]string{"--mode", "protected-emulator", "--fixture", "private"}, 2},
		{[]string{"--mode", "protected-emulator", "--stdin-config"}, 1},
	} {
		var out, diagnostics bytes.Buffer
		const input = `{"broker_password":"should-not-be-echoed"}`
		status := runInput(t.Context(), tc.args, strings.NewReader(input), &out, &diagnostics)
		if status != tc.status || out.Len() != 0 || strings.Contains(diagnostics.String(), "should-not-be-echoed") {
			t.Fatalf("unsupported or invalid configuration reported the wrong status: %d", status)
		}
	}
}

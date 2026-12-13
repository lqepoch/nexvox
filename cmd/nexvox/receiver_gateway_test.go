package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestReceiverGatewayRejectsMissingSignedStartupBeforeServing(t *testing.T) {
	var out, diagnostics bytes.Buffer
	if got := runInput(t.Context(), []string{"--mode", "receiver-gateway"}, nil, &out, &diagnostics); got != 2 || out.Len() != 0 {
		t.Fatalf("incomplete gateway invocation status=%d", got)
	}
	diagnostics.Reset()
	args := []string{"--mode", "receiver-gateway", "no-candidate", "no-approval", "no-signature", "no-certificate", "no-key", "no-ca"}
	if got := runInput(t.Context(), args, nil, &out, &diagnostics); got != 1 || out.Len() != 0 ||
		strings.TrimSpace(diagnostics.String()) != "approved receiver gateway unavailable" {
		t.Fatalf("unapproved gateway invocation status=%d", got)
	}
}

//go:build linux

package main

import (
	"context"
	"strings"
	"testing"
)

const tcpHeader = "  sl  local_address rem_address   st tx_queue rx_queue\n"

func TestPortBudgetCountsDistinctUnreservedLocalPorts(t *testing.T) {
	ipv4 := strings.NewReader(tcpHeader +
		"0: 0100007F:8000 00000000:0000 0A\n" +
		"1: 0100007F:8001 12345678:8003 06\n" +
		"2: 0100007F:8001 00000000:0000 01\n" +
		"3: 0100007F:7000 00000000:8004 01\n")
	ipv6 := strings.NewReader(tcpHeader +
		"0: 00000000000000000000000000000000:8001 0000:0000 0A\n" +
		"1: 00000000000000000000000000000000:8002 0000:0000 06\n")
	total, occupied, known := portBudget(t.Context(), 32768, 32775, "32768", ipv4, ipv6)
	if total != 7 || occupied != 2 || !known {
		t.Fatalf("unexpected port budget: slots=%d bound=%d known=%v", total, occupied, known)
	}
}

func TestPortBudgetNeverTreatsPartialSnapshotAsKnown(t *testing.T) {
	for name, input := range map[string]string{
		"invalid header": "sl other_address rem_address st\n",
		"truncated row":  tcpHeader + "0: 0100007F:8000\n",
		"non-hex port":   tcpHeader + "0: 0100007F:XXXX 00000000:0000 0A\n",
		"oversize row":   tcpHeader + strings.Repeat("a", tcpSnapshotMaxLine+1) + "\n",
		"too many rows":  tcpHeader + strings.Repeat("0: 0100007F:8000 00000000:0000 0A\n", tcpSnapshotMaxRows+1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, known := portBudget(t.Context(), 32768, 32775, "", strings.NewReader(input), strings.NewReader(tcpHeader)); known {
				t.Fatal("invalid telemetry treated as complete")
			}
		})
	}
	if _, _, known := portBudget(t.Context(), 32768, 32775, "", strings.NewReader(tcpHeader), nil); known {
		t.Fatal("missing family treated as complete")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, known := portBudget(ctx, 32768, 32775, "", strings.NewReader(tcpHeader), strings.NewReader(tcpHeader)); known {
		t.Fatal("canceled telemetry treated as complete")
	}
}

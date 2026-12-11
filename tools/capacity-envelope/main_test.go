package main

import (
	"bytes"
	"math"
	"strings"
	"testing"
)

func TestCalculate(t *testing.T) {
	tests := []struct {
		name                           string
		recipients, originals, payload uint64
		want                           estimate
		wantError                      string
	}{
		{"architecture scenario", 30_000, 30, 256, estimate{900_000, 1_843_200_000}, ""},
		{"no recipients", 0, math.MaxUint64, math.MaxUint64, estimate{}, ""},
		{"no originals", math.MaxUint64, 0, math.MaxUint64, estimate{}, ""},
		{"empty payload still has copies", math.MaxUint64, 1, 0, estimate{math.MaxUint64, 0}, ""},
		{"largest representable bit rate", math.MaxUint64 / 8, 1, 1, estimate{math.MaxUint64 / 8, math.MaxUint64 - 7}, ""},
		{"copies overflow even with empty payload", math.MaxUint64, 2, 0, estimate{}, "copies per second"},
		{"byte product overflow", math.MaxUint64, 1, 2, estimate{}, "payload bits per second"},
		{"byte rate fits but bit rate overflows", math.MaxUint64/8 + 1, 1, 1, estimate{}, "payload bits per second"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := calculate(tt.recipients, tt.originals, tt.payload)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) || got != (estimate{}) {
					t.Fatalf("calculate = %+v, %v; want zero result and %q error", got, err, tt.wantError)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("calculate = %+v, %v; want %+v, nil", got, err, tt.want)
			}
		})
	}
}

func TestRun(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		status     int
		wantStdout string
		wantStderr string
	}{
		{"defaults", nil, 0, "copies_per_second=900000\npayload_bits_per_second=1843200000\n", ""},
		{"override", []string{"-recipients=3", "-originals-per-second=2", "-payload-bytes=11"}, 0, "copies_per_second=6\npayload_bits_per_second=528\n", ""},
		{"negative", []string{"-recipients=-1"}, 2, "", "invalid value"},
		{"overflow", []string{"-payload-bytes=18446744073709551615"}, 2, "", "overflows uint64"},
		{"positional junk", []string{"extra"}, 2, "", "unexpected positional arguments"},
		{"help", []string{"-help"}, 0, "", "Usage"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if got := run(tt.args, &stdout, &stderr); got != tt.status || stdout.String() != tt.wantStdout ||
				(tt.wantStderr == "" && stderr.Len() != 0) || !strings.Contains(stderr.String(), tt.wantStderr) {
				t.Fatalf("exit=%d stdout=%q stderr=%q", got, stdout.String(), stderr.String())
			}
		})
	}
}

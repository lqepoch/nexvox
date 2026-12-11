package standalone

import (
	"errors"
	"testing"
	"time"
)

func TestDefaults(t *testing.T) {
	config := DefaultConfig()
	endpoint, err := config.Validate()
	if err != nil || endpoint.String() != "127.0.0.1:8080" || config.DrainTimeout != 5*time.Second {
		t.Fatalf("defaults = %+v, endpoint = %v, error = %v", config, endpoint, err)
	}
	if _, err := (Config{}).Validate(); !errors.Is(err, ErrListenAddress) {
		t.Fatalf("zero config: got %v, want %v", err, ErrListenAddress)
	}
}

func TestListenAddresses(t *testing.T) {
	valid := []struct {
		input, normalized string
	}{
		{"127.0.0.1:0", "127.0.0.1:0"},
		{"127.53.17.4:65535", "127.53.17.4:65535"},
		{"[::1]:443", "[::1]:443"},
		{"[0:0:0:0:0:0:0:1]:0", "[::1]:0"},
		{"[::ffff:127.0.0.1]:8080", "127.0.0.1:8080"},
	}
	for _, tt := range valid {
		t.Run(tt.input, func(t *testing.T) {
			config := DefaultConfig()
			config.ListenAddress = tt.input
			got, err := config.Validate()
			if err != nil || got.String() != tt.normalized {
				t.Fatalf("endpoint = %v, %v; want %s", got, err, tt.normalized)
			}
		})
	}

	invalid := []string{
		"", ":8080", "0.0.0.0:8080", "[::]:8080", "192.168.1.2:8080", "169.254.1.2:8080",
		"[fe80::1]:8080", "[fc00::1]:8080", "[::ffff:0.0.0.0]:8080", "[::ffff:10.0.0.1]:8080",
		"[::1%lo]:8080", "localhost:8080", "localhost.:8080", "127.1:8080",
		"127.0.0.1", "127.0.0.1:http", "127.0.0.1:65536", "127.0.0.1:-1",
		"127.0.0.1:1 ", "https://127.0.0.1:8080", "::1:8080",
	}
	for _, input := range invalid {
		t.Run(input, func(t *testing.T) {
			config := DefaultConfig()
			config.ListenAddress = input
			got, err := config.Validate()
			if got.IsValid() || !errors.Is(err, ErrListenAddress) {
				t.Fatalf("endpoint = %v, %v; want invalid endpoint and %v", got, err, ErrListenAddress)
			}
		})
	}
}

func TestDrainTimeoutBounds(t *testing.T) {
	tests := []struct {
		timeout time.Duration
		valid   bool
	}{
		{-time.Nanosecond, false},
		{0, false},
		{time.Nanosecond, true},
		{MaxDrainTimeout, true},
		{MaxDrainTimeout + time.Nanosecond, false},
	}
	for _, tt := range tests {
		t.Run(tt.timeout.String(), func(t *testing.T) {
			config := DefaultConfig()
			config.DrainTimeout = tt.timeout
			endpoint, err := config.Validate()
			if tt.valid {
				if err != nil || !endpoint.IsValid() {
					t.Fatalf("valid timeout rejected: %v", err)
				}
			} else if endpoint.IsValid() || !errors.Is(err, ErrDrainTimeout) {
				t.Fatalf("out-of-range timeout: got %v, %v; want invalid endpoint and %v", endpoint, err, ErrDrainTimeout)
			}
		})
	}
}

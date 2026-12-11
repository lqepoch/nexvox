package valkey

import (
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/centrifugal/centrifuge"
)

func TestTopologyContract(t *testing.T) {
	tlsBase := &tls.Config{}
	clusterConfig := Config{
		Mode: Cluster, Namespace: "NexVox-dev",
		Endpoints:         []string{"cluster1.example:6380", "clUster2.example:6380"},
		ShardedPartitions: 12, TLS: tlsBase,
	}
	cfg, err := clusterConfig.shardConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Address != "" || len(cfg.ClusterAddresses) != 2 || cfg.ClusterAddresses[1] != "cluster2.example:6380" ||
		cfg.ConnectTimeout != time.Second || cfg.IOTimeout != 4*time.Second ||
		cfg.TLSConfig == tlsBase || cfg.TLSConfig.MinVersion != tls.VersionTLS12 || tlsBase.MinVersion != 0 {
		t.Fatalf("wrong upstream configuration: %+v", cfg)
	}
	clusterConfig.Endpoints[1] = "replaced.example:6380"
	if cfg.ClusterAddresses[1] != "cluster2.example:6380" {
		t.Fatal("upstream config retained caller-owned endpoints")
	}
	local, err := (Config{
		Mode: Standalone, Namespace: "local", Endpoints: []string{"[::1]:6379"}, AllowInsecureLoopback: true,
	}).shardConfig()
	if err != nil || local.Address != "[::1]:6379" || len(local.ClusterAddresses) != 0 || local.TLSConfig != nil {
		t.Fatalf("wrong explicit local config: %+v; %v", local, err)
	}
}

func TestFailClosedConfiguration(t *testing.T) {
	valid := func() Config {
		return Config{Mode: Cluster, Namespace: "test", Endpoints: []string{"host.test:6320"}, TLS: &tls.Config{}}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
	}{
		{"missing topology", func(c *Config) { c.Mode = "" }},
		{"missing endpoints", func(c *Config) { c.Endpoints = nil }},
		{"too many addresses", func(c *Config) { c.Endpoints = make([]string, 9) }},
		{"credentials in address", func(c *Config) { c.Endpoints = []string{"u:p@host.test:6320"} }},
		{"duplicate cluster address", func(c *Config) { c.Endpoints = append(c.Endpoints, "HOST.test:6320") }},
		{"empty host", func(c *Config) { c.Endpoints[0] = ":6379" }},
		{"invalid port", func(c *Config) { c.Endpoints[0] = "host.test:70000" }},
		{"URL options", func(c *Config) { c.Endpoints[0] = "rediss://host.test:6379?tls_enabled=false" }},
		{"reserved namespace", func(c *Config) { c.Namespace = "not{namespace}" }},
		{"cluster plaintext", func(c *Config) { c.TLS = nil; c.AllowInsecureLoopback = true }},
		{"non-loopback plaintext", func(c *Config) { c.Mode = Standalone; c.TLS = nil; c.AllowInsecureLoopback = true }},
		{"disabled TLS peer verification", func(c *Config) { c.TLS.InsecureSkipVerify = true }},
		{"TLS downgraded", func(c *Config) { c.TLS.MinVersion = tls.VersionTLS11 }},
		{"conflicting TLS and insecure flag", func(c *Config) { c.AllowInsecureLoopback = true }},
		{"standalone shards", func(c *Config) { c.Mode = Standalone; c.ShardedPartitions = 1 }},
		{"partition explosion", func(c *Config) { c.ShardedPartitions = 129 }},
		{"connect timeout", func(c *Config) { c.ConnectTimeout = time.Hour }},
		{"IO timeout", func(c *Config) { c.IOTimeout = -1 }},
		{"presence too short", func(c *Config) { c.PresenceTTL = time.Second }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.mutate(&cfg)
			if _, err := cfg.shardConfig(); !errors.Is(err, errInvalid) {
				t.Fatalf("invalid config accepted or wrong error: %v", err)
			}
		})
	}
}

func TestUnreachableBrokerDoesNotFallBack(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	node, err := centrifuge.New(centrifuge.Config{})
	if err != nil {
		t.Fatal(err)
	}
	closeFn, err := Attach(node, Config{
		Mode: Standalone, Namespace: "unreachable", Endpoints: []string{address},
		AllowInsecureLoopback: true, ConnectTimeout: 90 * time.Millisecond,
		IOTimeout: 150 * time.Millisecond,
	})
	if closeFn != nil {
		closeFn()
		t.Fatal("unavailable broker silently installed a fallback")
	}
	if !errors.Is(err, errConnect) {
		t.Fatalf("expected sanitized connection error, got %v", err)
	}
}

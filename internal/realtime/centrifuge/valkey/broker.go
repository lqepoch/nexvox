// Package valkey binds Centrifuge's public Redis interfaces to a Valkey topology.
// Package valkey 将 Centrifuge 的公开 Redis 接口接入 Valkey 拓扑。
package valkey

import (
	"crypto/tls"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// Mode is the configured Valkey topology.
// Mode 表示已配置的 Valkey 拓扑。
type Mode string

const (
	// Standalone selects a single Valkey endpoint without partitioned Pub/Sub.
	// Standalone 选择单一 Valkey 端点，不启用分片发布订阅。
	Standalone Mode = "standalone"
	// Cluster selects Valkey Cluster; partitioned Pub/Sub must be explicitly configured.
	// Cluster 选择 Valkey 集群；分片发布订阅必须显式配置。
	Cluster Mode = "cluster"
)

var (
	errInvalid = errors.New("valkey: invalid broker configuration")
	errConnect = errors.New("valkey: unable to create broker connection")
)

// Config defines one explicit broker topology. All nodes of a deployment use the same namespace.
// Config 定义一个显式中间件拓扑。同一部署的所有节点必须使用相同命名空间。
type Config struct {
	Mode                  Mode
	Endpoints             []string
	Namespace             string
	TLS                   *tls.Config
	AllowInsecureLoopback bool
	ShardedPartitions     int
	ConnectTimeout        time.Duration
	IOTimeout             time.Duration
	PresenceTTL           time.Duration
	AuthCredentials       func(centrifuge.RedisAuthCredentialsContext) (centrifuge.RedisAuthCredentials, error)
	// Diagnostics is a borrowed pump for shard initialization failure only.
	// Diagnostics 是应用注入的日志队列，仅记录分片初始化失败。
	Diagnostics *logging.Pump
}

// Attach sets the broker, controller and presence manager before the node is started.
// Attach 在节点启动前设置消息中间件、控制器和在线状态管理器。
// The caller must run the node, shut it down and then call the returned close function.
// 调用方必须运行节点，并在节点关闭后调用返回的清理函数。
func Attach(node *centrifuge.Node, cfg Config) (func(), error) {
	if node == nil {
		return nil, errInvalid
	}
	shardConfig, err := cfg.shardConfig()
	if err != nil {
		return nil, err
	}

	shard, err := centrifuge.NewRedisShard(node, shardConfig)
	if err != nil {
		// Upstream dial errors can embed credentials from authentication callbacks.
		// 上游连接错误可能包含身份验证回调提供的凭证。
		// This says only that initialization failed, not that an existing
		// broker became unavailable. Success is not a health observation.
		// 这里只表示初始化失败，不表示现有中间件中断；成功也不代表健康。
		cfg.Diagnostics.TryLog(logging.Event{Module: logging.Broker, Code: logging.DependencyUnavailable, Reason: logging.DependencyFailed})
		return nil, errConnect
	}
	if got := shard.Mode(); (cfg.Mode == Standalone && got != centrifuge.RedisShardModeStandalone) ||
		(cfg.Mode == Cluster && got != centrifuge.RedisShardModeCluster) {
		shard.Close()
		return nil, errConnect
	}
	shards := []*centrifuge.RedisShard{shard}
	broker, err := centrifuge.NewRedisBroker(node, centrifuge.RedisBrokerConfig{
		Prefix:                     cfg.Namespace,
		Shards:                     shards,
		NumShardedPubSubPartitions: cfg.ShardedPartitions,
	})
	if err != nil {
		shard.Close()
		return nil, errInvalid
	}
	presence, err := centrifuge.NewRedisPresenceManager(node, centrifuge.RedisPresenceManagerConfig{
		Prefix:      cfg.Namespace,
		Shards:      shards,
		PresenceTTL: cfg.PresenceTTL,
	})
	if err != nil {
		shard.Close()
		return nil, errInvalid
	}
	node.SetBroker(broker)
	node.SetController(broker)
	node.SetPresenceManager(presence)
	return shard.Close, nil
}

func (cfg Config) shardConfig() (centrifuge.RedisShardConfig, error) {
	var upstream centrifuge.RedisShardConfig
	switch cfg.Mode {
	case Standalone:
		if len(cfg.Endpoints) != 1 || cfg.ShardedPartitions != 0 {
			return upstream, errInvalid
		}
	case Cluster:
		if len(cfg.Endpoints) == 0 || len(cfg.Endpoints) > 8 || cfg.ShardedPartitions < 0 || cfg.ShardedPartitions > 128 {
			return upstream, errInvalid
		}
	default:
		return upstream, errInvalid
	}
	if !validLabel(cfg.Namespace) || len(cfg.Namespace) > 48 {
		return upstream, errInvalid
	}
	// Reject plaintext unless standalone and explicitly loopback-only.
	// 除显式指定回环地址的单机模式外，拒绝明文连接。
	if cfg.TLS == nil && (!cfg.AllowInsecureLoopback || cfg.Mode != Standalone) {
		return upstream, errInvalid
	}
	if cfg.TLS != nil {
		if cfg.TLS.InsecureSkipVerify || cfg.AllowInsecureLoopback {
			return upstream, errInvalid
		}
		upstream.TLSConfig = cfg.TLS.Clone()
		if upstream.TLSConfig.MinVersion == 0 {
			upstream.TLSConfig.MinVersion = tls.VersionTLS12
		}
		if upstream.TLSConfig.MinVersion < tls.VersionTLS12 ||
			(upstream.TLSConfig.MaxVersion != 0 && upstream.TLSConfig.MaxVersion < upstream.TLSConfig.MinVersion) {
			return upstream, errInvalid
		}
	}

	endpoints := make([]string, 0, len(cfg.Endpoints))
	seen := make(map[string]bool, len(cfg.Endpoints))
	for _, raw := range cfg.Endpoints {
		endpoint, loopback, ok := parseEndpoint(raw)
		if !ok || seen[endpoint] || (cfg.TLS == nil && !loopback) {
			return upstream, errInvalid
		}
		seen[endpoint] = true
		endpoints = append(endpoints, endpoint)
	}
	upstream.ConnectTimeout = fallback(cfg.ConnectTimeout, time.Second)
	upstream.IOTimeout = fallback(cfg.IOTimeout, 4*time.Second)
	presence := fallback(cfg.PresenceTTL, time.Minute)
	if upstream.ConnectTimeout < 10*time.Millisecond || upstream.ConnectTimeout > 3*time.Second ||
		upstream.IOTimeout < 10*time.Millisecond || upstream.IOTimeout > 5*time.Second ||
		presence < time.Minute || presence > 5*time.Minute || presence%time.Second != 0 {
		return upstream, errInvalid
	}
	upstream.AuthCredentialsFn = cfg.AuthCredentials
	if cfg.Mode == Standalone {
		upstream.Address = endpoints[0]
	} else {
		upstream.ClusterAddresses = endpoints
	}
	return upstream, nil
}

func fallback(d, defaultValue time.Duration) time.Duration {
	if d == 0 {
		return defaultValue
	}
	return d
}

func parseEndpoint(s string) (string, bool, bool) {
	host, rawPort, err := net.SplitHostPort(s)
	if err != nil || len(host) == 0 || len(host) > 253 {
		return "", false, false
	}
	port, err := strconv.ParseUint(rawPort, 10, 16)
	if err != nil || port == 0 || rawPort != strconv.FormatUint(port, 10) {
		return "", false, false
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Zone() != "" || ip.IsUnspecified() || ip.IsMulticast() {
			return "", false, false
		}
		return net.JoinHostPort(ip.String(), rawPort), ip.IsLoopback(), true
	}
	for _, label := range strings.Split(host, ".") {
		if !validLabel(label) {
			return "", false, false
		}
	}
	return net.JoinHostPort(strings.ToLower(host), rawPort), false, true
}

func validLabel(label string) bool {
	if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
		return false
	}
	for i := range len(label) {
		b := label[i]
		if b != '-' && !(b >= 'a' && b <= 'z') && !(b >= 'A' && b <= 'Z') && !(b >= '0' && b <= '9') {
			return false
		}
	}
	return true
}

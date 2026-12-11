// Package standalone validates settings for the local development host.
// standalone 包校验本地开发节点的配置。
package standalone

import (
	"errors"
	"net/netip"
	"time"
)

const (
	// DefaultListenAddress exposes the developer listener only on IPv4 loopback.
	// DefaultListenAddress 仅在 IPv4 回环地址暴露开发监听端口。
	DefaultListenAddress = "127.0.0.1:8080"

	// DefaultDrainTimeout is the default standalone shutdown wait.
	// DefaultDrainTimeout 是独立节点的默认关闭等待时间。
	DefaultDrainTimeout = 5 * time.Second

	// MaxDrainTimeout caps standalone shutdown waiting.
	// MaxDrainTimeout 限制独立节点的最长关闭等待时间。
	MaxDrainTimeout = 30 * time.Second
)

var (
	// ErrListenAddress means the address is not a literal TCP loopback endpoint.
	// ErrListenAddress 表示该地址不是字面量 TCP 回环端点。
	ErrListenAddress = errors.New("standalone listener requires a literal loopback IP and numeric port")

	// ErrDrainTimeout means the timeout is outside (0, MaxDrainTimeout].
	// ErrDrainTimeout 表示超时时间不在 (0, MaxDrainTimeout] 范围内。
	ErrDrainTimeout = errors.New("standalone drain timeout must be positive and at most 30s")
)

// Config contains the developer-only raw settings. Its zero value is rejected.
// Config 包含仅供开发使用的原始配置；零值不被接受。
type Config struct {
	ListenAddress string
	DrainTimeout  time.Duration
}

// DefaultConfig returns explicit loopback-only defaults.
// DefaultConfig 返回明确限定于回环地址的默认配置。
func DefaultConfig() Config {
	return Config{ListenAddress: DefaultListenAddress, DrainTimeout: DefaultDrainTimeout}
}

// Validate returns the checked listener endpoint. Callers should bind the
// returned endpoint, not the original input. Port zero permits OS selection.
// Validate 返回校验后的监听端点。调用方应绑定返回值，而非原始输入。
// 端口为零时由操作系统选择端口。
func (c Config) Validate() (netip.AddrPort, error) {
	endpoint, err := netip.ParseAddrPort(c.ListenAddress)
	if err != nil {
		return netip.AddrPort{}, ErrListenAddress
	}
	address := endpoint.Addr()
	if address.Zone() != "" || !address.Unmap().IsLoopback() {
		return netip.AddrPort{}, ErrListenAddress
	}
	if c.DrainTimeout <= 0 || c.DrainTimeout > MaxDrainTimeout {
		return netip.AddrPort{}, ErrDrainTimeout
	}
	return netip.AddrPortFrom(address.Unmap(), endpoint.Port()), nil
}

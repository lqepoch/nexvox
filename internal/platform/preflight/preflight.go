// Package preflight validates explicit, reviewed production configuration without opening a listener or contacting AWS.
// Package preflight 校验明确且已审阅的生产配置，不开启监听或访问 AWS。
package preflight

import (
	"context"
	"errors"
	"math"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
)

var (
	// ErrDevelopment means a production candidate requested the local synthetic fixture.
	// ErrDevelopment 表示生产候选配置请求了本地模拟测试数据。
	ErrDevelopment = errors.New("development fixture is not allowed")
	// ErrDeployment means the profile, topology, or explicit region was not approved.
	// ErrDeployment 表示部署类型、拓扑或明确指定的区域未获批准。
	ErrDeployment = errors.New("unapproved production deployment")
	// ErrListener means the listener is not an approved private literal endpoint.
	// ErrListener 表示监听地址不是获准的私有字面端点。
	ErrListener = errors.New("unapproved private listener")
	// ErrTLS means the public origin or termination strategy failed validation.
	// ErrTLS 表示公开源站或终止策略未通过校验。
	ErrTLS = errors.New("unapproved public TLS boundary")
	// ErrOrigins means the browser allowlist contains an invalid or unapproved origin.
	// ErrOrigins 表示浏览器允许列表中有无效或未获准的源站。
	ErrOrigins = errors.New("unapproved browser origin configuration")
	// ErrIssuers means the configured issuer authority does not match approved exact bindings.
	// ErrIssuers 表示签发方权威配置与获准的确切绑定不匹配。
	ErrIssuers = errors.New("unapproved Cognito issuer configuration")
	// ErrTimeouts means explicit request budgets are missing, incoherent, or outside approved ranges.
	// ErrTimeouts 表示缺少显式请求时限、时限关系不一致或超出获准区间。
	ErrTimeouts = errors.New("unapproved production time budgets")
)

// Profile selects an independent deployment boundary, not a claim that its topology works.
// Profile 选择独立部署边界，不代表该拓扑已通过验证。
type Profile string

const (
	// Standalone is the independent customer-controlled EC2/ECS path.
	// Standalone 是客户自行控制的独立 EC2/ECS 路径。
	Standalone Profile = "standalone"
	// GameLift is a separately reviewed game-adjacent deployment profile.
	// GameLift 是须单独审阅的游戏相邻部署类型。
	GameLift Profile = "gamelift"
)

// GameLiftTopology separates the experiments in ADR-0005; it confers no lifecycle privilege.
// GameLiftTopology 区分 ADR-0005 的实验，不赋予生命周期权限。
type GameLiftTopology string

const (
	// ManagedEC2Adjunct selects the managed EC2 adjunct experiment.
	// ManagedEC2Adjunct 选择托管 EC2 配套进程实验。
	ManagedEC2Adjunct GameLiftTopology = "managed-ec2-adjunct"
	// ManagedContainerSupport selects the managed-container support experiment.
	// ManagedContainerSupport 选择托管容器支持实验。
	ManagedContainerSupport GameLiftTopology = "managed-container-support"
	// IndependentFleet selects the separate GameLift fleet experiment.
	// IndependentFleet 选择独立 GameLift Fleet 实验。
	IndependentFleet GameLiftTopology = "independent-fleet"
)

// Deployment pins an exact profile, optional GameLift variant, and non-default workload Region.
// Deployment 固定确切的部署类型、可选 GameLift 变体及非默认的工作负载区域。
type Deployment struct {
	Profile          Profile
	GameLiftTopology GameLiftTopology
	Region           string
}

// TLSBoundary represents the approved public WSS termination strategy only.
// TLSBoundary 仅表示获准的公开 WSS 终止策略。
type TLSBoundary string

// CustomerEdgeTLS is the reference customer-controlled public WSS edge.
// CustomerEdgeTLS 是参考架构中的客户控制公开 WSS 边缘。
const CustomerEdgeTLS TLSBoundary = "customer-edge"

// IssuerBinding pins the allowed tenant and Cognito token-verification policy, not subject claims.
// IssuerBinding 固定获准的租户及 Cognito 令牌验证策略，不依据主体声明。
type IssuerBinding struct {
	Tenant  channel.TenantID
	Cognito cognito.Config
}

// Timeouts contains explicit budgets for the selected production topology.
// Timeouts 包含为选定生产拓扑明确配置的时限。
// ReadRequest includes the header. Authority must fit the write budget.
// ReadRequest 包含读取请求头的时间，Authority 不得超过写出时限。
type Timeouts struct {
	ReadHeader, ReadRequest, Write, Idle, Authority, Drain time.Duration
}

// TimeoutBounds supplies reviewed positive minima and maxima; there are no implied defaults.
// TimeoutBounds 提供经审阅的正数下限及上限，不设隐式默认值。
type TimeoutBounds struct {
	Min, Max Timeouts
}

// Config is an untrusted proposed deployment configuration. It has no credential or fixture-path field.
// Config 是不可信的拟部署配置，不包含凭据或测试文件路径字段。
type Config struct {
	Deployment            Deployment
	ListenAddress         string
	TLS                   TLSBoundary
	PublicWSSOrigin       string
	BrowserOrigins        []string
	Issuers               []IssuerBinding
	Timeouts              Timeouts
	UseDevelopmentFixture bool
}

// Approval must come from a separately trusted review, not the proposed config.
// Approval 必须来自独立可信审阅，而不是拟部署配置自身。
// ListenerPort pins the backend TCP port separately from approved private address ranges.
// ListenerPort 独立于获准的私有地址范围，固定后端 TCP 端口。
// This checks configuration compatibility, not ownership of a certificate, VPC, or AWS account.
// 仅校验配置兼容性，不验证证书、VPC 或 AWS 账号的所有权。
type Approval struct {
	Deployment      Deployment
	PrivateNetworks []netip.Prefix
	ListenerPort    uint16
	TLS             TLSBoundary
	PublicWSSOrigin string
	BrowserOrigins  []string
	Issuers         []IssuerBinding
	Timeouts        TimeoutBounds
}

const (
	maxEntries = 64
	maxURL     = 2048
)

var (
	regionShape = regexp.MustCompile(`^[a-z]{2}(-[a-z0-9]+)+-[1-9][0-9]?$`)
	hostLabel   = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	clientID    = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
	opaqueAud   = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,256}$`)
	privateNet  = [...]netip.Prefix{
		netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("172.16.0.0/12"),
		netip.MustParsePrefix("192.168.0.0/16"), netip.MustParsePrefix("fc00::/7"),
	}
)

// Validate checks a production candidate against explicit approved constraints and never reads env, files or external services.
// Validate 依据明确获准的约束校验生产候选配置，不读取环境、文件或外部服务。
// Success means only that the declared inputs fit the reviewed subset; it is not readiness or deployment approval.
// 成功仅表示声明的输入符合已审阅子集，不代表就绪或部署批准。
func Validate(c Config, a Approval) error {
	switch {
	case c.UseDevelopmentFixture:
		return ErrDevelopment
	case !validDeployment(c.Deployment) || c.Deployment != a.Deployment:
		return ErrDeployment
	case !validListener(c.ListenAddress, a.PrivateNetworks, a.ListenerPort):
		return ErrListener
	case c.TLS != CustomerEdgeTLS || c.TLS != a.TLS || c.PublicWSSOrigin != a.PublicWSSOrigin ||
		!validURL(c.PublicWSSOrigin, "wss", false):
		return ErrTLS
	case !validOrigins(c.BrowserOrigins, a.BrowserOrigins):
		return ErrOrigins
	case !validIssuerBindings(c.Issuers, a.Issuers):
		return ErrIssuers
	case !validTimeouts(c.Timeouts, a.Timeouts):
		return ErrTimeouts
	default:
		return nil
	}
}

func validDeployment(d Deployment) bool {
	if len(d.Region) > 64 || !regionShape.MatchString(d.Region) {
		return false
	}
	switch d.Profile {
	case Standalone:
		return d.GameLiftTopology == ""
	case GameLift:
		return d.GameLiftTopology == ManagedEC2Adjunct ||
			d.GameLiftTopology == ManagedContainerSupport || d.GameLiftTopology == IndependentFleet
	default:
		return false
	}
}

func validListener(raw string, allowed []netip.Prefix, port uint16) bool {
	if port == 0 || len(raw) > 128 || len(allowed) == 0 || len(allowed) > maxEntries {
		return false
	}
	endpoint, err := netip.ParseAddrPort(raw)
	addr := endpoint.Addr()
	if err != nil || endpoint.Port() != port || addr.Zone() != "" || addr.Is4In6() || !addr.IsPrivate() {
		return false
	}
	match := false
	for _, prefix := range allowed {
		if !prefix.IsValid() || prefix != prefix.Masked() || prefix.Addr().Is4In6() {
			return false
		}
		protected := false
		for _, block := range privateNet {
			if prefix.Bits() >= block.Bits() && block.Contains(prefix.Addr()) {
				protected = true
				break
			}
		}
		if !protected {
			return false
		}
		match = match || prefix.Contains(addr)
	}
	return match
}

func validURL(raw, scheme string, pathAllowed bool) bool {
	if len(raw) == 0 || len(raw) > maxURL || strings.ContainsAny(raw, "*?#\\%") {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != scheme || u.User != nil || (!pathAllowed && u.Path != "") ||
		raw != scheme+"://"+u.Host+u.Path {
		return false
	}
	host := u.Hostname()
	if len(host) < 3 || len(host) > 253 || host != strings.ToLower(host) || !strings.Contains(host, ".") ||
		strings.HasSuffix(host, ".localhost") {
		return false
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if !hostLabel.MatchString(label) {
			return false
		}
	}
	if u.Host == host {
		return true
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	return err == nil && port != 0 && port != 443 && u.Host == host+":"+strconv.FormatUint(port, 10)
}

func validOrigins(actual, approved []string) bool {
	if len(actual) > maxEntries || len(approved) > maxEntries {
		return false
	}
	allowed := make(map[string]bool, len(approved))
	for _, origin := range approved {
		if !validURL(origin, "https", false) || allowed[origin] {
			return false
		}
		allowed[origin] = true
	}
	for _, origin := range actual {
		if !allowed[origin] {
			return false
		}
		delete(allowed, origin)
	}
	return true
}

func issuerIndex(bindings []IssuerBinding) (map[string]IssuerBinding, bool) {
	if len(bindings) == 0 || len(bindings) > maxEntries {
		return nil, false
	}
	byIssuer := make(map[string]IssuerBinding, len(bindings))
	pools := make(map[string]struct{}, len(bindings))
	for _, b := range bindings {
		c := b.Cognito
		if b.Tenant.String() == "" || !validURL(c.Issuer, "https", true) || !clientID.MatchString(c.ClientID) ||
			(c.Audience != "" && !validAudience(c.Audience)) || !validScopes(c.RequiredScopes) {
			return nil, false
		}
		// Reuse the pure constructor checks of the actual verifier and JWKS issuer parser.
		// 复用实际验证器及 JWKS 签发方解析器的无 I/O 构造校验。
		v, err := cognito.New(c)
		if err != nil {
			return nil, false
		}
		if _, err := cognito.NewJWKSLoader(context.Background(), v); err != nil {
			return nil, false
		}
		u, _ := url.Parse(c.Issuer)
		pool := strings.TrimPrefix(u.Host, "issuer-") + u.Path
		if _, duplicate := pools[pool]; duplicate {
			return nil, false
		}
		pools[pool] = struct{}{}
		byIssuer[c.Issuer] = b
	}
	return byIssuer, true
}

func validAudience(raw string) bool {
	if strings.Contains(raw, "://") {
		return validURL(raw, "https", true)
	}
	return opaqueAud.MatchString(raw)
}

func validScopes(scopes []string) bool {
	if len(scopes) == 0 || len(scopes) > maxEntries {
		return false
	}
	seen := make(map[string]bool, len(scopes))
	for _, item := range scopes {
		if len(item) == 0 || len(item) > 256 || seen[item] {
			return false
		}
		for i := 0; i < len(item); i++ {
			if c := item[i]; c < '!' || c > '~' || c == '"' || c == '\\' {
				return false
			}
		}
		seen[item] = true
	}
	return true
}

func validIssuerBindings(actual, approved []IssuerBinding) bool {
	candidate, valid := issuerIndex(actual)
	if !valid {
		return false
	}
	allowed, valid := issuerIndex(approved)
	if !valid {
		return false
	}
	for issuer, b := range candidate {
		a, found := allowed[issuer]
		if !found || a.Tenant != b.Tenant || a.Cognito.ClientID != b.Cognito.ClientID ||
			a.Cognito.Audience != b.Cognito.Audience || a.Cognito.MaxKeyAge != b.Cognito.MaxKeyAge ||
			!sameScopes(a.Cognito.RequiredScopes, b.Cognito.RequiredScopes) {
			return false
		}
	}
	return true
}

func sameScopes(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	set := make(map[string]bool, len(a))
	for _, scope := range a {
		set[scope] = true
	}
	for _, scope := range b {
		if !set[scope] {
			return false
		}
	}
	return true
}

func budgets(t Timeouts) [6]time.Duration {
	return [6]time.Duration{t.ReadHeader, t.ReadRequest, t.Write, t.Idle, t.Authority, t.Drain}
}

func validTimeouts(t Timeouts, b TimeoutBounds) bool {
	low, high := budgets(b.Min), budgets(b.Max)
	for i, selected := range budgets(t) {
		if low[i] <= 0 || high[i] == time.Duration(math.MaxInt64) || low[i] > high[i] ||
			selected < low[i] || selected > high[i] {
			return false
		}
	}
	return t.ReadHeader <= t.ReadRequest && t.Authority <= t.Write
}

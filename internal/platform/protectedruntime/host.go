// Package protectedruntime composes HTTPS session exchange and fresh World admission.
// protectedruntime 组装 HTTPS 会话交换和世界频道新准入。
package protectedruntime

import (
	"bytes"
	"context"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/protectedchat"
	"github.com/lqepoch/nexvox/internal/app/rosterstatus"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
	"github.com/lqepoch/nexvox/internal/platform/transporthost"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
	"github.com/lqepoch/nexvox/internal/service/history"
	"github.com/lqepoch/nexvox/internal/service/report"
)

const websocketPath = "/connection/websocket"

// ErrConfig rejects incomplete providers, authority, listener or operation bounds.
// ErrConfig 拒绝不完整的提供方、权威、监听器或操作时限。
var ErrConfig = errors.New("invalid protected ingress configuration")

// SessionStore is one authority for issuing, binding, and sealed revalidation.
// SessionStore 是统一负责签发、关联和密封复核的权威提供方。
type SessionStore = protectedchat.SessionStore

// Config requires independently owned authority and a trusted certificate.
// Config 要求独立管理的权威和可信证书。
// Providers and the certificate private key must remain valid and immutable through shutdown.
// 提供方和证书私钥须在关闭之前保持有效及不可变。
type Config struct {
	Accounts    identity.CognitoAccount
	Sessions    SessionStore
	Session     identity.SessionConfig
	Authorize   func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error
	Certificate tls.Certificate
	// DirectTLSName opts the owned loopback listener into exact DNS Host and SNI.
	// DirectTLSName 让自有回环监听器显式使用确切的 DNS Host 与 SNI。
	DirectTLSName string
	// AdvertisedHTTPSPort overrides the named authority, not the physical listener.
	// Zero keeps the bound port; an explicit 443 omits it from Host and Origin.
	// AdvertisedHTTPSPort 覆盖命名访问地址的端口，不改变实际监听端口。
	// 零值保留监听端口；显式 443 时 Host 和 Origin 不带端口。
	AdvertisedHTTPSPort uint16
	Diagnostics         httpapi.SendDiagnostics
	WorldSend           *WorldSendConfig
	WorldAudience       *WorldAudienceConfig
	WorldBootstrap      *WorldBootstrapConfig
	WorldReports        *WorldReportConfig
	PrivateTest         *PrivateTestConfig
	PrivateInbox        *PrivateInboxConfig
	TimedEvents         *TimedEventsConfig
	GroupTest           *GroupTestConfig
	// LocalRegistry must read the same authority as Sessions, without needing write capability.
	// LocalRegistry 须读取与 Sessions 相同的权威来源，无需写入权限。
	LocalRegistry *sessionregistry.Registry
	// IdleRecheck enables bounded loopback reconciliation independent of notification delivery.
	// IdleRecheck 启用不依赖通知投递的有界回环复核。
	IdleRecheck *IdleRecheckConfig
	Exchange    time.Duration
	ReadHeader  time.Duration
	ReadRequest time.Duration
	Write       time.Duration
	Idle        time.Duration
	Drain       time.Duration
}

// WorldSendConfig opts into local protected REST send; it never enables direct realtime publishing.
// WorldSendConfig 显式启用本地受保护 REST 发送；不启用直接实时发布。
type WorldSendConfig struct {
	Authorize send.ProtectedAuthorizer
	Append    send.ProtectedAppender
	Settings  send.Config
	Timeout   time.Duration
}

// WorldBootstrapConfig enables an explicit owned recovery bootstrap; no managed profile accepts it.
// WorldBootstrapConfig 启用显式自有恢复引导，受管配置不接受此选项。
type WorldBootstrapConfig struct {
	Load               centrifuge.LoadOwnedWorldSnapshot
	Timeout            time.Duration
	SharedPositionSync bool
	Replies            func(context.Context, identity.SessionReference, channel.WorldChannelKey, message.ID) (message.Envelope, error)
}

// WorldReportConfig mounts separate protected player and operator workflows for one owned World.
// WorldReportConfig 为一个自有世界挂载分离的受保护玩家及审核流程。
type WorldReportConfig struct {
	AuthenticateOperator func(context.Context, string) (identity.Authenticated, error)
	Submit               func(context.Context, identity.SessionReference, report.Command) (message.ID, error)
	List                 func(context.Context, identity.Authenticated, string) (report.CasePage, error)
	Evidence             func(context.Context, identity.Authenticated, message.ID) (message.Envelope, error)
	Resolve              func(context.Context, identity.Authenticated, message.ID, uint64, report.Disposition, message.ID) (report.Case, error)
}

// PrivateTestConfig opts a directly owned IPv4 loopback test host into anchored private operations.
// PrivateTestConfig 让直接控制的 IPv4 回环测试主机显式启用带锚点的私信操作。
type PrivateTestConfig struct {
	Sessions   *identity.ProtectedSessions
	Operations httpapi.PrivateTestOperations
	Timeout    time.Duration
}

// PrivateInboxConfig mounts the product API with explicit anchored sessions and verified storage.
// PrivateInboxConfig 使用显式锚点会话和经核验的存储挂载产品 API。
type PrivateInboxConfig struct {
	Sessions   *identity.ProtectedSessions
	Operations httpapi.PrivateInboxOperations
	Timeout    time.Duration
}

// TimedEventsConfig mounts workload control and the same bounded event subscription authority.
// TimedEventsConfig 挂载工作负载控制及同一套有界活动订阅权限。
type TimedEventsConfig struct {
	Scope        channel.ChannelScope
	Auth         *identity.WorkloadAuthenticator
	Operations   httpapi.TimedEventControlOperations
	Player       httpapi.TimedEventPlayerOperations
	Observe      func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error)
	ObserveSend  func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error)
	StatusRoster func(context.Context, identity.ProtectedActor, channel.RoutingKey, []identity.UserID) ([]identity.RosterStatusSubject, error)
	Activity     rosterstatus.Activity
	Lease        time.Duration
	Timeout      time.Duration
}

// GroupTestConfig binds one owned route to separate subscribe and ephemeral send authority.
// GroupTestConfig 将一个自有路由绑定到独立的订阅与临时发送权威。
type GroupTestConfig struct {
	Route         channel.RoutingKey
	Observe       func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error)
	AuthorizeSend func(context.Context, identity.ProtectedActor, channel.RoutingKey) error
	Lease         time.Duration
	Timeout       time.Duration
}

// WorldAudienceConfig opts the local protected host into one revisioned subscribed route.
// WorldAudienceConfig 显式让本地受保护宿主使用一个版本化订阅路由。
type WorldAudienceConfig struct {
	Route  channel.WorldChannelKey
	Read   worldruntime.AudienceReader
	Timing worldruntime.AudienceConfig
	// Broker is explicitly local and optional; no generic attachment is admitted.
	// Broker 明确限于本地且为可选项，不接受通用连接工厂。
	Broker *valkey.ProtectedLoopback
	// Dispatch is an optional trusted owner, with no network-facing endpoint.
	// Dispatch 是可选的可信所有者，不新增网络入口。
	Dispatch worldruntime.ProtectedDispatch
	// Stream is prepared before serving and run under the local host's authority lifecycle.
	// Stream 在开始服务前准备，并在本地主机权威生命周期内运行。
	Stream WorldStreamPrepare
	// LeasedStream is an exclusive owned fixture option, not a receiver capability.
	// LeasedStream 是互斥的自有测试选项，不是接收网关能力。
	LeasedStream LeasedWorldStreamPrepare
	// DueRepair is an exclusive local writer option with no physical Stream reader.
	// DueRepair 是独占的本地写入选项，不启动物理流读取器。
	DueRepair OwnedAudienceRepairPrepare
}

// Host owns one local protected ingress listener and its opted-in delivery owners.
// Host 持有单一的本地受保护入口监听器及显式启用的投递所有者。
type Host struct {
	addr     netip.AddrPort
	done     chan struct{}
	result   error
	dispatch func(context.Context, channel.WorldChannelKey, message.ID, string, bool) error
}

// Start takes ownership of an already-bound literal loopback listener even on failure.
// Start 接管已绑定的字面回环监听器，失败时也负责关闭。
// The caller retains provider ownership and must coordinate provider release.
// 调用方保留提供方所有权，并须协调其释放。
func Start(ctx context.Context, listener net.Listener, cfg Config) (*Host, error) {
	return start(ctx, listener, cfg, nil)
}

func start(ctx context.Context, listener net.Listener, cfg Config, managed *managedIngress) (*Host, error) {
	if absentOwner(listener) {
		return nil, ErrConfig
	}
	handedOff := false
	defer func() {
		if !handedOff {
			_ = listener.Close()
		}
	}()
	if ctx == nil || ctx.Err() != nil || !validConfig(cfg) {
		return nil, ErrConfig
	}
	addr, ok := exactLoopback(listener.Addr())
	if managed == nil {
		if !ok || !validCertificate(certificateName(addr, cfg.DirectTLSName), cfg.Certificate, time.Now()) {
			return nil, ErrConfig
		}
	} else {
		addr, ok = literalTCPAddress(listener.Addr())
		if !ok || addr != managed.policy.Listen || !managed.stillValid() {
			return nil, ErrConfig
		}
	}
	if p := cfg.PrivateTest; p != nil {
		if cfg.DirectTLSName != "" || addr.Addr() != netip.MustParseAddr("127.0.0.1") ||
			!p.Sessions.PrivateAudienceIsolatedFrom(cfg.Session) || p.Timeout <= 0 || p.Timeout >= cfg.Write {
			return nil, ErrConfig
		}
	}
	if p := cfg.PrivateInbox; p != nil {
		if managed != nil || cfg.PrivateTest != nil || cfg.DirectTLSName != "" || addr.Addr() != netip.MustParseAddr("127.0.0.1") ||
			!p.Sessions.PrivateAudienceIsolatedFrom(cfg.Session) || p.Timeout <= 0 || p.Timeout >= cfg.Write {
			return nil, ErrConfig
		}
	}

	if e := cfg.TimedEvents; e != nil {
		if managed != nil || cfg.GroupTest != nil || cfg.DirectTLSName != "" || addr.Addr() != netip.MustParseAddr("127.0.0.1") ||
			cfg.WorldAudience == nil || cfg.WorldAudience.Broker == nil || !e.Scope.Valid() || e.Scope.Tenant() != cfg.Session.Tenant ||
			e.Scope.World() != cfg.WorldAudience.Route.World() || e.Timeout <= 0 || e.Timeout >= cfg.Write {
			return nil, ErrConfig
		}
	}

	if g := cfg.GroupTest; g != nil {
		if cfg.DirectTLSName != "" || addr.Addr() != netip.MustParseAddr("127.0.0.1") ||
			cfg.WorldAudience == nil || cfg.WorldAudience.Broker == nil || g.Observe == nil || g.AuthorizeSend == nil ||
			!g.Route.Valid() || g.Route.Scope().Tenant() != cfg.Session.Tenant ||
			g.Route.Scope().World() != cfg.WorldAudience.Route.World() || g.Timeout <= 0 || g.Timeout >= cfg.Write {
			return nil, ErrConfig
		}
	}
	if cfg.LocalRegistry != nil {
		registry := cfg.LocalRegistry
		if lease := registry.FreshnessLease(); lease != 0 &&
			(cfg.IdleRecheck == nil || cfg.IdleRecheck.Interval+cfg.IdleRecheck.Budget >= lease) {
			return nil, ErrConfig
		}
	}
	applicationConfig := protectedchat.Config{
		Accounts: cfg.Accounts, Store: cfg.Sessions, Session: cfg.Session, Subscribe: cfg.Authorize,
	}
	if w := cfg.WorldSend; w != nil {
		if w.Timeout <= 0 || w.Timeout >= cfg.Write {
			return nil, ErrConfig
		}
		applicationConfig.WorldSend = &protectedchat.WorldSendConfig{
			Authorize: w.Authorize, Append: w.Append, Settings: w.Settings,
		}
	}
	application, err := protectedchat.New(applicationConfig)
	if err != nil {
		return nil, ErrConfig
	}
	authority, cancelAuthority := context.WithCancel(ctx)
	var audience *worldruntime.AudienceOwner
	var localBroker *valkey.ProtectedLoopback
	defer func() {
		if !handedOff {
			cancelAuthority()
			if audience != nil {
				wait, stop := context.WithTimeout(context.WithoutCancel(ctx), cfg.Drain)
				defer stop()
				select {
				case <-audience.Done():
				case <-wait.Done():
				}
			}
		}
	}()
	if cfg.WorldAudience != nil {
		w := cfg.WorldAudience
		localBroker = w.Broker
		audience, err = worldruntime.StartAudience(authority, w.Route, w.Read, w.Timing)
		if err != nil {
			return nil, ErrConfig
		}
	}
	exchange, err := httpapi.NewProtectedExchangeHandler(ownedExchange{authority, application}, cfg.Exchange, cfg.Diagnostics)
	if err != nil {
		return nil, ErrConfig
	}
	var sendIngress http.Handler
	if cfg.WorldSend != nil {
		w := cfg.WorldSend
		replies := cfg.WorldBootstrap != nil && cfg.WorldBootstrap.Replies != nil
		sendIngress, err = worldruntime.NewProtectedIngress(application, w.Timeout, cfg.Diagnostics, replies)
		if err != nil {
			return nil, ErrConfig
		}
	}
	var privateExchange, privateOperations http.Handler
	if p := cfg.PrivateTest; p != nil {
		privateExchange, err = httpapi.NewProtectedPrivateTestExchangeHandler(p.Sessions, cfg.Exchange, cfg.Diagnostics)
		if err != nil {
			return nil, ErrConfig
		}
		privateOperations, err = httpapi.NewProtectedPrivateTestHandler(p.Sessions, p.Operations, p.Timeout, cfg.Diagnostics)
		if err != nil {
			return nil, ErrConfig
		}
	}
	var inboxExchange, inboxOperations http.Handler
	if p := cfg.PrivateInbox; p != nil {
		inboxExchange, err = httpapi.NewPrivateExchangeHandler(p.Sessions, cfg.Exchange, cfg.Diagnostics)
		if err != nil {
			return nil, ErrConfig
		}
		inboxOperations, err = httpapi.NewPrivateInboxHandler(p.Sessions, p.Operations, p.Timeout, cfg.Diagnostics)
		if err != nil {
			return nil, ErrConfig
		}
	}

	var group *centrifuge.OwnedGroup
	var groupSend func(context.Context, identity.ProtectedActor, channel.RoutingKey) error
	if g := cfg.GroupTest; g != nil {
		group, err = centrifuge.NewRenewingOwnedGroup(g.Route, g.Observe, g.Lease)
		if err != nil {
			return nil, ErrConfig
		}
		groupSend = g.AuthorizeSend
	}
	var timedControl, timedPlayer http.Handler
	var timedSend func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error)
	var statusRoster func(context.Context, identity.ProtectedActor, channel.RoutingKey, []identity.UserID) ([]identity.RosterStatusSubject, error)
	var eventActivity rosterstatus.Activity
	if e := cfg.TimedEvents; e != nil {
		timedControl, err = httpapi.NewTimedEventControlHandler(e.Scope, e.Auth, e.Operations, e.Timeout, cfg.Diagnostics)
		if err != nil {
			return nil, ErrConfig
		}
		timedPlayer, err = httpapi.NewTimedEventPlayerHandler(e.Scope, application.Bind, e.Player, e.Timeout, cfg.Diagnostics)
		if err != nil || e.ObserveSend == nil {
			return nil, ErrConfig
		}
		timedSend = e.ObserveSend
		statusRoster, eventActivity = e.StatusRoster, e.Activity

		group, err = centrifuge.NewTimedEventGroups(e.Scope, e.Observe, e.Lease)
		if err != nil {
			return nil, ErrConfig
		}
	}

	var phase lifecycle.Lifecycle
	unavailable := func(w http.ResponseWriter) {
		w.Header().Set("Cache-Control", "private, no-store")
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	processGate, err := transporthost.NewIngressAdmission(ctx, &phase, unavailable)
	if err != nil {
		return nil, ErrConfig
	}
	authorityGate, err := transporthost.NewIngressAdmission(authority, &phase, unavailable)
	if err != nil {
		return nil, ErrConfig
	}
	var managedBroker *valkey.ProtectedManagedGateway
	var originCheck func(*http.Request) bool
	if managed != nil {
		managedBroker = managed.broker
		originCheck = gatewayOriginPolicy(managed.policy.BrowserOrigins)
	}
	var nativeRecovery *centrifuge.OwnedNativeRecoveryConfig
	if cfg.WorldBootstrap != nil {
		nativeRecovery = &centrifuge.OwnedNativeRecoveryConfig{Route: cfg.WorldAudience.Route, SharedPositionSync: cfg.WorldBootstrap.SharedPositionSync}
	}
	rt, err := centrifuge.New(centrifuge.Config{
		ProtectedWorld: &centrifuge.ProtectedWorldConfig{
			Bind: application.Bind, Authorize: application.AuthorizeSubscription, LocalRegistry: cfg.LocalRegistry, Audience: audience, LocalBroker: localBroker,
			OwnedGroup: group, AuthorizeOwnedGroupSend: groupSend, ObserveTimedEventSend: timedSend, AuthorizeEventRoster: statusRoster, EventActivity: eventActivity, ManagedGatewayBroker: managedBroker, GatewayOriginCheck: originCheck,
			NativeWorldRecovery: nativeRecovery,
			Admit: func() (context.Context, func(), bool) {
				complete, accepted := authorityGate.Acquire()
				return authority, complete, accepted
			},
		},
		Diagnostics: cfg.Diagnostics,
	})
	if err != nil {
		return nil, ErrConfig
	}
	defer func() {
		if !handedOff {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.Drain)
			defer cancel()
			_ = rt.Shutdown(cleanup)
		}
	}()
	mux := http.NewServeMux()
	mux.Handle(httpapi.ProtectedExchangePath, processGate.Command(exchange))
	ownedRequest := func(handler http.Handler) http.Handler {
		return authorityGate.AuthorityCommand(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "private, no-store")
			handler.ServeHTTP(w, r)
		}))
	}
	if rt.HasSelfConnectionControl() {
		selfConnections := httpapi.NewSelfConnectionsHandler(application.Bind, rt.SelfConnections, rt.RequestSelfDisconnect)
		mux.Handle(httpapi.SelfConnectionsPath, ownedRequest(selfConnections))
		mux.Handle(httpapi.SelfConnectionsPath+"/", ownedRequest(selfConnections))
	}
	if sendIngress != nil {
		mux.Handle(httpapi.SendMessagePath, ownedRequest(sendIngress))
	}
	if bootstrap := cfg.WorldBootstrap; bootstrap != nil {
		handler, err := httpapi.NewProtectedWorldBootstrapHandler(bootstrap.Timeout, func(call context.Context, credential string) (httpapi.ProtectedWorldBootstrap, error) {
			empty := httpapi.ProtectedWorldBootstrap{}
			ref, err := application.Bind(call, credential)
			if errors.Is(err, identity.ErrUnauthenticated) {
				return empty, httpapi.ErrUnauthenticated
			}
			if err != nil {
				return empty, httpapi.ErrUnavailable
			}
			snapshot, err := rt.PrepareOwnedWorldSnapshot(call, ref, bootstrap.Load)
			if err != nil || call.Err() != nil || authority.Err() != nil {
				return empty, httpapi.ErrNotFound
			}
			return httpapi.ProtectedWorldBootstrap{Channel: snapshot.Channel, Epoch: snapshot.Position.Epoch,
				Offset: snapshot.Position.Offset, Ticket: snapshot.Ticket(), Messages: snapshot.Messages}, nil
		})
		if err != nil {
			return nil, ErrConfig
		}
		mux.Handle(httpapi.ProtectedWorldBootstrapPath, ownedRequest(handler))
		if bootstrap.Replies != nil {
			contextHandler, err := httpapi.NewProtectedWorldReplyContextHandler(2*time.Second, func(call context.Context, bearer string, reply message.ID) (message.Envelope, error) {
				ref, err := application.Bind(call, bearer)
				if errors.Is(err, identity.ErrUnauthenticated) {
					return message.Envelope{}, httpapi.ErrUnauthenticated
				}
				if err != nil {
					return message.Envelope{}, httpapi.ErrUnavailable
				}
				item, err := bootstrap.Replies(call, ref, cfg.WorldAudience.Route, reply)
				if errors.Is(err, history.ErrNotFound) {
					return message.Envelope{}, httpapi.ErrNotFound
				}
				if err != nil || call.Err() != nil || authority.Err() != nil {
					return message.Envelope{}, httpapi.ErrUnavailable
				}
				return item, nil
			}, cfg.Diagnostics)
			if err != nil {
				return nil, ErrConfig
			}
			mux.Handle(httpapi.ProtectedWorldReplyContextPath, ownedRequest(contextHandler))
		}
	}
	if cfg.WorldReports != nil {
		reports, err := mountWorldReports(cfg.WorldReports, cfg.WorldAudience.Route, application, cfg.Diagnostics)
		if err != nil {
			return nil, ErrConfig
		}
		mux.Handle(httpapi.WorldReportPath, ownedRequest(reports))
		mux.Handle(httpapi.WorldReportControlPath+"/", ownedRequest(reports))
		console := ownedRequest(httpapi.WorldReportConsole())
		mux.Handle(httpapi.WorldReportControlPath+"/console", console)
		mux.Handle(httpapi.WorldReportControlPath+"/console.js", console)
	}
	if g := cfg.GroupTest; g != nil {
		ingress, err := httpapi.NewProtectedGroupTestHandler(g.Route, g.Timeout, rt.SendOwnedGroup)
		if err != nil {
			return nil, ErrConfig
		}
		mux.Handle(httpapi.GroupTestSendPath, ownedRequest(ingress))
	}
	if privateExchange != nil {
		mux.Handle(httpapi.PrivateTestExchangePath, ownedRequest(privateExchange))
		mux.Handle(httpapi.PrivateTestSendPath, ownedRequest(privateOperations))
		mux.Handle(httpapi.PrivateTestRecentPath, ownedRequest(privateOperations))
		if cfg.PrivateTest.Operations.Acknowledge != nil {
			mux.Handle(httpapi.PrivateTestAcknowledgePath, ownedRequest(privateOperations))
		}
	}
	if inboxExchange != nil {
		mux.Handle(httpapi.PrivateExchangePath, ownedRequest(inboxExchange))
		for _, path := range []string{httpapi.PrivateSendPath, httpapi.PrivateInboxPath, httpapi.PrivateHistoryPath, httpapi.PrivateReadPath} {
			mux.Handle(path, ownedRequest(inboxOperations))
		}
	}

	if timedControl != nil {
		publish, err := httpapi.NewTimedEventSendHandler(cfg.TimedEvents.Scope, cfg.TimedEvents.Timeout, rt.SendOwnedGroup)
		if err != nil {
			return nil, ErrConfig
		}
		var roster http.Handler
		if cfg.TimedEvents.StatusRoster != nil {
			roster, err = httpapi.NewEventRosterStatusHandler(cfg.TimedEvents.Scope, cfg.TimedEvents.Timeout, rt.EventRosterStatus, cfg.Diagnostics)
			if err != nil {
				return nil, ErrConfig
			}
		}

		mux.Handle(httpapi.TimedEventControlPath, ownedRequest(timedControl))
		mux.Handle(httpapi.TimedEventControlPath+"/", ownedRequest(timedControl))
		mux.Handle(httpapi.TimedEventPlayerPath, ownedRequest(timedPlayer))
		mux.Handle(httpapi.TimedEventPlayerPath+"/", ownedRequest(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/messages"):
				publish.ServeHTTP(w, r)
			case roster != nil && strings.HasSuffix(r.URL.Path, httpapi.TimedEventRosterStatusSuffix):
				roster.ServeHTTP(w, r)
			default:
				timedPlayer.ServeHTTP(w, r)
			}
		})))
	}

	mux.Handle("GET "+websocketPath, processGate.Upgrade(rt))
	if managed != nil {
		mux.HandleFunc("GET /healthz/ready", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Cache-Control", "private, no-store")
			if phase.State() != lifecycle.Ready || authority.Err() != nil || audience.Revision(cfg.WorldAudience.Route) == 0 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}
	handler := localHTTPS(addr, cfg.DirectTLSName, cfg.AdvertisedHTTPSPort, mux)
	tlsConfig := localTLS(cfg)
	if managed != nil {
		handler, err = gatewayHTTPS(managed.policy, mux)
		if err != nil {
			return nil, err
		}
		tlsConfig = managed.tls
	}
	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: cfg.ReadHeader, ReadTimeout: cfg.ReadRequest,
		WriteTimeout: cfg.Write, IdleTimeout: cfg.Idle, MaxHeaderBytes: 16 * 1024,
		ErrorLog: log.New(io.Discard, "", 0),
	}

	h := &Host{addr: addr, done: make(chan struct{})}
	var runStream func(context.Context) error
	if w := cfg.WorldAudience; w != nil && (!absentOwner(w.Dispatch) || w.LeasedStream != nil || w.DueRepair != nil) {
		exact := w.Route
		scope := func(call context.Context, route channel.WorldChannelKey, id message.ID, run worldruntime.ProtectedDispatchRun) error {
			if call == nil || run == nil || authority.Err() != nil || route != exact || id.String() == "" || audience.Revision(route) == 0 {
				return ErrConfig
			}
			complete, admitted := authorityGate.Acquire()
			if !admitted {
				return ErrConfig
			}
			defer complete()
			bounded, cancel := context.WithTimeout(call, 3*time.Second)
			defer cancel()
			stop := context.AfterFunc(authority, cancel)
			defer stop()
			if authority.Err() != nil || bounded.Err() != nil || audience.Revision(route) == 0 {
				return ErrConfig
			}
			return run(bounded, func(publishCtx context.Context, confirmed channel.WorldChannelKey, env message.Envelope) error {
				if confirmed != route || env.ID() != id {
					return ErrConfig
				}
				return rt.PublishProtectedAudience(publishCtx, confirmed, env)
			})
		}
		if !absentOwner(w.Dispatch) {
			trusted := w.Dispatch
			h.dispatch = func(call context.Context, route channel.WorldChannelKey, id message.ID, owner string, recoverExpired bool) error {
				return scope(call, route, id, func(bounded context.Context, publish worldruntime.ProtectedPublication) error {
					if recoverExpired {
						return trusted.RecoverExact(bounded, route, id, owner, publish)
					}
					return trusted.DispatchExact(bounded, route, id, owner, publish)
				})
			}
		}
		if w.Stream != nil || w.LeasedStream != nil || w.DueRepair != nil {
			prepare, stop := context.WithTimeout(authority, cfg.Drain)
			var prepareErr error
			if w.DueRepair != nil {
				boundScope := func(call context.Context, route channel.WorldChannelKey, revision uint64, id message.ID,
					run func(context.Context, worldruntime.ProtectedAudiencePublication) error,
				) error {
					if run == nil || revision == 0 || audience.Revision(route) != revision {
						return ErrConfig
					}
					return scope(call, route, id, func(bounded context.Context, _ worldruntime.ProtectedPublication) error {
						if audience.Revision(route) != revision {
							return ErrConfig
						}
						return run(bounded, func(publishCtx context.Context, confirmed channel.WorldChannelKey, pinned uint64, env message.Envelope) error {
							if confirmed != route || env.ID() != id || pinned != revision {
								return ErrConfig
							}
							return rt.PublishProtectedAudienceAtRevision(publishCtx, confirmed, pinned, env)
						})
					})
				}
				runStream, prepareErr = w.DueRepair(prepare, w.Route, boundScope)
			} else if w.LeasedStream != nil {
				runStream, prepareErr = w.LeasedStream(prepare, w.Route, scope)
			} else {
				runStream, prepareErr = w.Stream(prepare, w.Route, h.DispatchProtected)
			}
			valid := prepare.Err() == nil
			stop()
			if !valid || prepareErr != nil || runStream == nil {
				return nil, ErrWorldStream
			}
		}
	}
	if managed != nil && (awaitGatewayAudience(authority, audience, cfg.WorldAudience.Route, cfg.Exchange) != nil || !managed.stillValid()) {
		return nil, ErrConfig
	}
	ownedTLS := tls.NewListener(listener, tlsConfig)
	if ctx.Err() != nil || !phase.MarkReady() {
		return nil, ErrConfig
	}
	host, err := transporthost.Start(server, ownedTLS, rt.Shutdown)
	if err != nil {
		return nil, ErrConfig
	}
	handedOff = true
	var rechecked <-chan struct{}
	if cfg.IdleRecheck != nil {
		rechecked = startIdleRecheck(authority, cfg.LocalRegistry, *cfg.IdleRecheck, cfg.Diagnostics)
	}
	var streamFinished <-chan error
	if runStream != nil {
		streamFinished = startWorldStream(authority, audience, cfg.WorldAudience.Route, runStream)
	}
	go func() {
		defer close(h.done)
		var streamFailed error
		select {
		case <-ctx.Done():
		case <-host.Done():
		case <-streamFinished:
			streamFinished = nil
			if authority.Err() == nil {
				streamFailed = ErrWorldStream
			}
		}
		h.result = errors.Join(streamFailed, host.DrainOwned(ctx, &phase, cfg.Drain, cancelAuthority, func(stop context.Context) error {
			if streamFinished != nil {
				select {
				case <-streamFinished:
				case <-stop.Done():
					return stop.Err()
				}
			}
			if rechecked != nil {
				select {
				case <-rechecked:
				case <-stop.Done():
					return stop.Err()
				}
			}
			if audience != nil {
				select {
				case <-audience.Done():
				case <-stop.Done():
					return stop.Err()
				}
			}
			return nil
		}))
	}()
	return h, nil
}

// DispatchProtected is an in-process owner invocation. No HTTP or WebSocket route exposes it.
// DispatchProtected 是进程内所有者调用，不经 HTTP 或 WebSocket 路由暴露。
func (h *Host) DispatchProtected(ctx context.Context, route channel.WorldChannelKey, id message.ID, owner string) error {
	if h == nil || h.dispatch == nil {
		return ErrConfig
	}
	return h.dispatch(ctx, route, id, owner, false)
}

// RecoverProtected is an in-process owner invocation limited to an expired, never-started reservation.
// RecoverProtected 是进程内所有者调用，仅限已过期且从未开始发布的预留。
func (h *Host) RecoverProtected(ctx context.Context, route channel.WorldChannelKey, id message.ID, owner string) error {
	if h == nil || h.dispatch == nil {
		return ErrConfig
	}
	return h.dispatch(ctx, route, id, owner, true)
}

// Addr returns the owned literal backend address.
// Addr 返回所管理的字面量后端地址。
func (h *Host) Addr() netip.AddrPort { return h.addr }

// Wait waits for the existing owner to cancel or Serve to finish, plus bounded cleanup.
// Success confirms admitted HTTPS and synchronous WSS authority operations
// drained, optional local authority and stream readers exited, and the realtime node shut down.
// An error is not proof of drain; work owned by providers remains outside this contract.
// Wait 等待现有所有者取消或 Serve 结束，以及有界清理。
// 成功确认已准入的 HTTPS 及同步 WSS 权威操作排空、可选的本地权威和流读取器退出、实时节点关闭。
// 错误不能证明排空，也不涵盖提供方自有的异步任务。
func (h *Host) Wait() error { <-h.done; return h.result }

// ownedExchange cancels only provider work, preserving HTTP response and WSS drain ownership.
// ownedExchange 仅取消提供方工作，保留 HTTP 响应及 WSS 排空的所有权。
type ownedExchange struct {
	owner       context.Context
	application *protectedchat.Application
}

func (e ownedExchange) Exchange(request context.Context, credential string, character message.ID) (identity.SessionBearer, time.Time, error) {
	if e.owner.Err() != nil {
		return identity.SessionBearer{}, time.Time{}, identity.ErrUnavailable
	}
	op, cancel := context.WithCancel(request)
	defer cancel()
	unlink := context.AfterFunc(e.owner, cancel)
	defer unlink()
	bearer, expiry, err := e.application.Exchange(op, credential, character)
	// Check synchronously rather than depending on the cancellation callback being scheduled.
	// 同步检查，不依赖取消回调是否已被调度。
	if e.owner.Err() != nil {
		return identity.SessionBearer{}, time.Time{}, identity.ErrUnavailable
	}
	return bearer, expiry, err
}

func exactLoopback(raw net.Addr) (netip.AddrPort, bool) {
	tcp, ok := raw.(*net.TCPAddr)
	if !ok || tcp == nil {
		return netip.AddrPort{}, false
	}
	addr := tcp.AddrPort()
	return addr, addr.Port() != 0 && (addr.Addr() == netip.MustParseAddr("127.0.0.1") || addr.Addr() == netip.IPv6Loopback())
}

func validConfig(c Config) bool {
	if r := c.WorldReports; r != nil && (c.WorldBootstrap == nil || c.WorldAudience == nil || c.DirectTLSName != "" ||
		c.Write <= 3*time.Second || r.AuthenticateOperator == nil || r.Submit == nil || r.List == nil || r.Evidence == nil || r.Resolve == nil) {
		return false
	}
	if b := c.WorldBootstrap; b != nil && (c.WorldAudience == nil || c.WorldAudience.Broker == nil ||
		c.WorldAudience.DueRepair == nil || c.WorldSend == nil || c.GroupTest != nil || c.PrivateTest != nil || c.PrivateInbox != nil || c.TimedEvents != nil ||
		b.Load == nil || b.Timeout <= 0 || b.Timeout > 5*time.Second || b.Timeout > c.Write ||
		(b.Replies != nil && (c.DirectTLSName != "" || c.Write <= 2*time.Second))) {
		return false
	}
	if c.IdleRecheck != nil && (c.LocalRegistry == nil || !c.IdleRecheck.valid(c.Drain)) {
		return false
	}
	if w := c.WorldAudience; w != nil && (!w.Route.Valid() || w.Route.Tenant() != c.Session.Tenant || w.Read == nil ||
		c.LocalRegistry == nil || c.LocalRegistry.FreshnessLease() == 0 || c.IdleRecheck == nil ||
		(!absentOwner(w.Dispatch) && w.Broker == nil) ||
		(w.Stream != nil && (absentOwner(w.Dispatch) || c.WorldSend == nil)) ||
		(w.LeasedStream != nil && (w.Stream != nil || !absentOwner(w.Dispatch) || c.WorldSend == nil || w.Broker == nil)) ||
		(w.DueRepair != nil && (w.Stream != nil || w.LeasedStream != nil || !absentOwner(w.Dispatch) || c.WorldSend == nil || w.Broker == nil))) {
		return false
	}
	if absentOwner(c.Accounts) || absentOwner(c.Sessions) || c.Authorize == nil ||
		absentOwner(c.Certificate.PrivateKey) || len(c.Certificate.Certificate) < 1 || len(c.Certificate.Certificate) > 8 ||
		c.Exchange > 5*time.Second || c.Exchange > c.Write || c.ReadHeader > c.ReadRequest ||
		c.DirectTLSName != "" && !validDirectTLSName(c.DirectTLSName) || c.AdvertisedHTTPSPort != 0 && c.DirectTLSName == "" {
		return false
	}
	for _, budget := range []time.Duration{c.Exchange, c.ReadHeader, c.ReadRequest, c.Write, c.Idle, c.Drain} {
		if budget <= 0 || budget > 15*time.Second {
			return false
		}
	}
	bytes := 0
	for _, der := range c.Certificate.Certificate {
		if len(der) == 0 || len(der) > 64*1024-bytes {
			return false
		}
		bytes += len(der)
	}
	return true
}

func absentOwner(owner any) bool {
	if owner == nil {
		return true
	}
	value := reflect.ValueOf(owner)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func certificateName(addr netip.AddrPort, directName string) string {
	if directName != "" {
		return directName
	}
	return addr.Addr().String()
}

func validDirectTLSName(name string) bool {
	if len(name) < 3 || len(name) > 253 || !strings.Contains(name, ".") {
		return false
	}
	if _, err := netip.ParseAddr(name); err == nil {
		return false
	}
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	return true
}

func validCertificate(name string, cfg tls.Certificate, now time.Time) bool {
	key, ok := cfg.PrivateKey.(crypto.Signer)
	if !ok || absentOwner(key) {
		return false
	}
	var leaf *x509.Certificate
	for i, der := range cfg.Certificate {
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return false
		}
		if i == 0 {
			leaf = cert
		}
	}
	if leaf == nil || now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) || leaf.VerifyHostname(name) != nil {
		return false
	}
	actual, err := x509.MarshalPKIXPublicKey(key.Public())
	wanted, certErr := x509.MarshalPKIXPublicKey(leaf.PublicKey)
	return err == nil && certErr == nil && bytes.Equal(actual, wanted)
}

func directHTTPSAuthority(addr netip.AddrPort, name string, advertisedPort uint16) string {
	if name == "" {
		return addr.String()
	}
	switch advertisedPort {
	case 443:
		return name
	case 0:
		advertisedPort = addr.Port()
	}
	return net.JoinHostPort(name, strconv.Itoa(int(advertisedPort)))
}

func detachedServerCertificate(cert tls.Certificate) tls.Certificate {
	cert.Leaf = nil
	cert.Certificate = slices.Clone(cert.Certificate)
	for i, der := range cert.Certificate {
		cert.Certificate[i] = slices.Clone(der)
	}
	return cert
}

func localTLS(cfg Config) *tls.Config {
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{detachedServerCertificate(cfg.Certificate)}, SessionTicketsDisabled: true,
	}
	if name := cfg.DirectTLSName; name != "" {
		tlsConfig.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if hello.ServerName != name {
				return nil, ErrConfig
			}
			return nil, nil
		}
	}
	return tlsConfig
}

func localHTTPS(addr netip.AddrPort, name string, advertisedPort uint16, next http.Handler) http.Handler {
	host := directHTTPSAuthority(addr, name, advertisedPort)
	origin := "https://" + host
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := netip.ParseAddrPort(r.RemoteAddr)
		origins := r.Header.Values("Origin")
		if err != nil || !peer.Addr().IsLoopback() || r.TLS == nil || name != "" && r.TLS.ServerName != name ||
			!transporthost.MatchesDirectAuthority(r, host) ||
			len(origins) > 1 || len(origins) == 1 && origins[0] != origin {
			w.Header().Set("Cache-Control", "private, no-store")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Package localchat composes the single-tenant loopback chat proof.
// localchat 包组装单租户回环聊天验证环境。
package localchat

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"sync"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/app/systemannouncement"
	"github.com/lqepoch/nexvox/internal/app/trade"
	"github.com/lqepoch/nexvox/internal/app/worldbroadcast"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/platform/lifecycle"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

var (
	// ErrConfig rejects missing authentication, policy, or invalid local budgets.
	// ErrConfig 表示缺少认证或策略，或本地预算无效。
	ErrConfig = errors.New("invalid local chat configuration")
	// ErrClosed means the application no longer admits work.
	// ErrClosed 表示应用不再接收工作。
	ErrClosed = errors.New("local chat is draining or closed")
)

// Identity is a verifier-resolved user and validity limit, not request data.
// Identity 是验证器解析的用户及其有效期，不是请求数据。
type Identity struct {
	Actor     send.VerifiedActor
	ExpiresAt time.Time
}

// TradeHistoryConfig is optional exact-route volatile retention, not recovery.
// TradeHistoryConfig 是可选的确切路由易失保留配置，不是恢复。
type TradeHistoryConfig struct {
	Route channel.RoutingKey
	Size  int
	TTL   time.Duration
}

// Config requires a trusted identity verifier and policy for this proof tenant.
// Provide a loopback listener and HTTP timeouts in the enclosing server.
// Config 要求为验证租户提供可信的身份验证器和策略。外部宿主需负责回环监听与 HTTP 超时。
type Config struct {
	OperationBudget             *centrifuge.OperationBudgetConfig
	System                      *systemannouncement.Config
	Verify                      func(context.Context, string) (Identity, error)
	Check                       func(context.Context, send.VerifiedActor, channel.WorldChannelKey, authorization.Action) error
	Memory                      memory.Config
	Send                        send.Config
	Dispatch                    dispatch.Config
	Trade                       *trade.Config
	TradeHistory                *TradeHistoryConfig
	WorldDirect                 *worldbroadcast.Config
	WorldHistory                *WorldHistoryConfig
	AuthorizeAllianceSubscribe  centrifuge.AuthorizeTypedSubscribe
	AuthorizeGuildSubscribe     centrifuge.AuthorizeTypedSubscribe
	AuthorizePartySubscribe     centrifuge.AuthorizeTypedSubscribe
	AuthorizeRaidSubscribe      centrifuge.AuthorizeTypedSubscribe
	AuthorizeMapSubscribe       centrifuge.AuthorizeTypedSubscribe
	AuthorizeProximitySubscribe centrifuge.AuthorizeTypedSubscribe
	Diagnostics                 centrifuge.DiagnosticRecorder // Optional process-owned diagnostics. 可选的进程级诊断。
}

// Chat owns volatile storage and an embedded Centrifuge node; it opens no listener.
// Chat 管理易失性存储和嵌入式 Centrifuge 节点，不自行开启监听。
type Chat struct {
	life lifecycle.Lifecycle

	sendHandler          http.Handler
	worldHistory         http.Handler
	worldHistoryHide     http.Handler
	worldHistoryEdit     http.Handler
	worldBookmark        http.Handler
	worldBookmarkSummary http.Handler
	realtime             *centrifuge.Adapter
	dispatcher           *dispatch.Dispatcher
	trade                *trade.Service
	worldDirect          *worldbroadcast.Service
	system               *systemannouncement.Service
	closeOnce            sync.Once
	closeErr             error
}

// New constructs the local acceptance and publication paths. No production
// credential or persistence provider is selected implicitly.
// New 构造本地接收与发布路径，不隐式选择生产凭证或持久化服务。
func New(cfg Config) (*Chat, error) {
	if cfg.Verify == nil || cfg.Check == nil || cfg.Dispatch.Tenant.String() == "" ||
		cfg.TradeHistory != nil && cfg.Trade == nil {
		return nil, ErrConfig
	}
	repo, err := memory.NewRepository(cfg.Memory)
	if err != nil {
		return nil, ErrConfig
	}
	appendTo, err := memory.NewSendAppender(repo)
	if err != nil {
		return nil, ErrConfig
	}
	policy := checkPolicy{check: cfg.Check}
	sender, err := send.New(policy, appendTo, cfg.Send)
	if err != nil {
		return nil, ErrConfig
	}

	verify := verifier{verify: cfg.Verify, tenant: cfg.Dispatch.Tenant}
	handler, err := httpapi.NewSendHandlerWithDiagnostics(verify, restSender{service: sender}, cfg.Send.Timeout, cfg.Diagnostics)
	if err != nil {
		return nil, ErrConfig
	}
	worldHistory, worldBookmark, worldBookmarkSummary, err := buildWorldHistory(repo, verify, cfg)
	if err != nil {
		return nil, err
	}
	worldHistoryHide, err := buildWorldHistoryHide(repo, verify, cfg)
	if err != nil {
		return nil, err
	}
	worldHistoryEdit, err := buildWorldHistoryEdit(repo, verify, cfg)
	if err != nil {
		return nil, err
	}

	var tradeService *trade.Service
	var systemService *systemannouncement.Service
	realtimeConfig := centrifuge.Config{
		OperationBudget:             cfg.OperationBudget,
		Authenticate:                verify.authenticateRealtime,
		AuthorizeSubscribe:          policy.authorizeSubscribe,
		AuthorizeAllianceSubscribe:  cfg.AuthorizeAllianceSubscribe,
		AuthorizeGuildSubscribe:     cfg.AuthorizeGuildSubscribe,
		AuthorizePartySubscribe:     cfg.AuthorizePartySubscribe,
		AuthorizeRaidSubscribe:      cfg.AuthorizeRaidSubscribe,
		AuthorizeMapSubscribe:       cfg.AuthorizeMapSubscribe,
		AuthorizeProximitySubscribe: cfg.AuthorizeProximitySubscribe,
		Diagnostics:                 cfg.Diagnostics,
	}
	if cfg.Trade != nil {
		tradeConfig := *cfg.Trade
		if tradeConfig.Scope.Tenant() != cfg.Dispatch.Tenant {
			return nil, ErrConfig
		}
		realtimeConfig.AuthorizeTradeSubscribe = func(ctx context.Context, subject centrifuge.Subject, key channel.RoutingKey) error {
			if tradeService == nil || subject.TenantID != tradeConfig.Scope.Tenant().String() {
				return authorization.ErrDenied
			}
			return tradeService.AuthorizeSubscribe(ctx, trade.Player{Scope: tradeConfig.Scope, Subject: subject.UserID, ExpiresAt: subject.ExpiresAt}, key)
		}
		realtimeConfig.TradeV2Route = tradeConfig.V2Route
		if (cfg.TradeHistory != nil) != tradeConfig.AllowHistory {
			return nil, ErrConfig
		}
		if h := cfg.TradeHistory; h != nil {
			if h.Route.Scope() != tradeConfig.Scope {
				return nil, ErrConfig
			}
			realtimeConfig.TradeHistory = &centrifuge.TradeHistoryConfig{
				Route: h.Route, Size: h.Size, TTL: h.TTL,
				Authorize: func(ctx context.Context, subject centrifuge.Subject, key channel.RoutingKey) (func(context.Context) error, error) {
					if tradeService == nil || subject.TenantID != tradeConfig.Scope.Tenant().String() {
						return nil, authorization.ErrDenied
					}
					player := trade.Player{Scope: tradeConfig.Scope, Subject: subject.UserID, ExpiresAt: subject.ExpiresAt}
					permit, err := tradeService.AuthorizeHistory(ctx, player, key)
					if err != nil {
						return nil, err
					}
					return func(ctx context.Context) error { return tradeService.RecheckHistory(ctx, player, key, permit) }, nil
				},
			}
		}
	}
	if cfg.System != nil {
		systemConfig := *cfg.System
		if systemConfig.Route.Scope().Tenant() != cfg.Dispatch.Tenant {
			return nil, ErrConfig
		}
		realtimeConfig.AuthorizeSystemSubscribe = func(ctx context.Context, subject centrifuge.Subject, key channel.RoutingKey) error {
			scope := systemConfig.Route.Scope()
			if systemService == nil || subject.TenantID != scope.Tenant().String() {
				return authorization.ErrDenied
			}
			return systemService.AuthorizeSubscribe(ctx, systemannouncement.Viewer{Scope: scope, Account: subject.UserID, ExpiresAt: subject.ExpiresAt}, key)
		}
	}
	rt, err := centrifuge.New(realtimeConfig)
	if err != nil {
		return nil, errors.New("local chat realtime startup failed")
	}
	if cfg.Trade != nil {
		tradeService, err = trade.New(*cfg.Trade, rt)
		if err != nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			return nil, errors.Join(ErrConfig, rt.Shutdown(ctx))
		}
	}
	if cfg.System != nil {
		systemService, err = systemannouncement.New(*cfg.System, rt)
		if err != nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			return nil, errors.Join(ErrConfig, rt.Shutdown(ctx))
		}
	}
	var worldDirect *worldbroadcast.Service
	if cfg.WorldDirect != nil {
		if cfg.WorldDirect.Route.Tenant() != cfg.Dispatch.Tenant {
			err = ErrConfig
		} else {
			worldDirect, err = worldbroadcast.New(*cfg.WorldDirect, rt)
		}
		if err != nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			return nil, errors.Join(ErrConfig, rt.Shutdown(ctx))
		}
	}
	// Use the same process recorder as the realtime adapter.
	// 使用与实时适配器相同的进程记录器。
	cfg.Dispatch.Diagnostics = cfg.Diagnostics
	d, err := dispatch.New(repo.DispatchOutbox(), rt, cfg.Dispatch)
	if err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return nil, errors.Join(ErrConfig, rt.Shutdown(ctx))
	}
	chat := &Chat{sendHandler: handler, worldHistory: worldHistory, worldHistoryHide: worldHistoryHide, worldHistoryEdit: worldHistoryEdit, worldBookmark: worldBookmark, worldBookmarkSummary: worldBookmarkSummary, realtime: rt, dispatcher: d, trade: tradeService, worldDirect: worldDirect, system: systemService}
	chat.life.MarkReady()
	return chat, nil
}

// SendHandler exposes the real REST handler to local callers only.
// SendHandler 仅向本地调用方提供真实 REST 处理器。
func (c *Chat) SendHandler() http.Handler { return c.localOnly(c.sendHandler, true) }

// WebSocketHandler exposes the real Centrifuge transport to local callers only.
// WebSocketHandler 仅向本地调用方提供真实 Centrifuge 传输层。
func (c *Chat) WebSocketHandler() http.Handler { return c.localOnly(c.realtime, false) }

// Trade returns the optional shared Trade service for the enclosing trusted host.
// Trade 将可选的共享交易服务返回给外层可信宿主。
func (c *Chat) Trade() *trade.Service { return c.trade }

// WorldDirect returns the optional direct broadcaster for the trusted host.
// WorldDirect 将可选的直接广播服务返回给可信宿主。
func (c *Chat) WorldDirect() *worldbroadcast.Service { return c.worldDirect }

// DispatchOnce performs one explicit poll. It does not run a background worker.
// DispatchOnce 执行一次显式轮询，不启动后台工作进程。
func (c *Chat) DispatchOnce(ctx context.Context) (dispatch.Stats, error) {
	complete, ok := c.life.Admit()
	if !ok {
		return dispatch.Stats{}, ErrClosed
	}
	defer complete()
	return c.dispatcher.RunOnce(ctx)
}

// Close stops admission, drains active requests/polls, then disconnects clients.
// If draining times out, the caller can retry Close with a fresh context.
// Close 停止准入、排空活动请求和轮询，再断开客户端。排空超时时，
// 调用方可使用新的上下文重试 Close。
func (c *Chat) Close(ctx context.Context) error {
	if err := c.life.Drain(ctx); err != nil {
		return err
	}
	c.closeOnce.Do(func() { c.closeErr = c.realtime.Shutdown(ctx) })
	return c.closeErr
}

func (c *Chat) localOnly(next http.Handler, trackRequest bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := netip.ParseAddrPort(r.RemoteAddr)
		if err != nil || !peer.Addr().Unmap().IsLoopback() {
			http.Error(w, "loopback requests only", http.StatusForbidden)
			return
		}
		if !trackRequest {
			// Centrifuge owns upgraded sessions; counting an open socket as work
			// would let a socket delay the shutdown that needs to close it.
			// 升级后的会话由 Centrifuge 管理，避免套接字占用排空计数而延迟关闭自身。
			if c.life.State() != lifecycle.Ready {
				http.Error(w, "local chat is closed", http.StatusServiceUnavailable)
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		complete, ok := c.life.Admit()
		if !ok {
			http.Error(w, "local chat is closed", http.StatusServiceUnavailable)
			return
		}
		defer complete()
		next.ServeHTTP(w, r)
	})
}

type verifier struct {
	verify func(context.Context, string) (Identity, error)
	tenant channel.TenantID
}

func (v verifier) resolve(ctx context.Context, token string) (Identity, error) {
	id, err := v.verify(ctx, token)
	_, subjectErr := message.ParseID(id.Actor.Subject)
	if err != nil || ctx.Err() != nil || subjectErr != nil || id.Actor.Tenant != v.tenant ||
		!id.ExpiresAt.After(time.Now()) {
		return Identity{}, httpapi.ErrUnauthenticated
	}
	return id, nil
}

func (v verifier) Authenticate(ctx context.Context, token string) (httpapi.Actor, error) {
	id, err := v.resolve(ctx, token)
	if err != nil {
		return httpapi.Actor{}, err
	}
	// The REST DTO carries no expiry, so require identity validity through its full request budget.
	// REST 数据不携带过期时间，因此要求身份在整个请求预算内保持有效。
	if deadline, ok := ctx.Deadline(); !ok || !id.ExpiresAt.After(deadline) {
		return httpapi.Actor{}, httpapi.ErrUnauthenticated
	}
	return httpapi.Actor{Tenant: id.Actor.Tenant, Subject: id.Actor.Subject}, nil
}

func (v verifier) authenticateRealtime(ctx context.Context, token string) (centrifuge.Subject, error) {
	id, err := v.resolve(ctx, token)
	if err != nil {
		return centrifuge.Subject{}, err
	}
	return centrifuge.Subject{TenantID: id.Actor.Tenant.String(), UserID: id.Actor.Subject, ExpiresAt: id.ExpiresAt}, nil
}

type checkPolicy struct {
	check func(context.Context, send.VerifiedActor, channel.WorldChannelKey, authorization.Action) error
}

func (p checkPolicy) AuthorizeSend(ctx context.Context, actor send.VerifiedActor, scope channel.WorldChannelKey) error {
	return p.check(ctx, actor, scope, authorization.Publish)
}

func (p checkPolicy) authorizeSubscribe(ctx context.Context, subject centrifuge.Subject, scope channel.WorldChannelKey) error {
	tenant, err := channel.ParseTenantID(subject.TenantID)
	if err != nil || tenant != scope.Tenant() || !subject.ExpiresAt.After(time.Now()) {
		return authorization.ErrDenied
	}
	return p.check(ctx, send.VerifiedActor{Tenant: tenant, Subject: subject.UserID}, scope, authorization.Subscribe)
}

type restSender struct{ service *send.Service }

func (r restSender) SendMessage(ctx context.Context, request httpapi.SendCommand) (httpapi.SendReceipt, error) {
	result, err := r.service.Send(ctx, send.VerifiedActor{Tenant: request.Actor.Tenant, Subject: request.Actor.Subject},
		send.Command{Route: request.Channel, IdempotencyKey: request.IdempotencyKey, Body: request.Body})
	var limited send.RateLimited
	switch {
	case errors.As(err, &limited):
		return httpapi.SendReceipt{}, httpapi.SendRateLimited{RetryAfter: limited.RetryAfter}
	case err == nil:
		return httpapi.SendReceipt{ID: result.MessageID, Delivery: result.Delivery}, nil
	case errors.Is(err, send.ErrDenied):
		return httpapi.SendReceipt{}, httpapi.ErrDenied
	case errors.Is(err, send.ErrInvalid):
		return httpapi.SendReceipt{}, httpapi.ErrInvalidRequest
	case errors.Is(err, send.ErrConflict):
		return httpapi.SendReceipt{}, httpapi.ErrConflict
	default:
		return httpapi.SendReceipt{}, httpapi.ErrUnavailable
	}
}

// System exposes the configured ordinary announcement service, or nil.
// System 返回已配置的普通公告服务，未配置时返回空。
func (c *Chat) System() *systemannouncement.Service { return c.system }

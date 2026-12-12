// Package centrifuge adapts the upstream realtime transport to server-owned policy.
// Package centrifuge 将上游实时传输接入服务端策略。
package centrifuge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

const (
	policyTimeout  = 2 * time.Second
	maxChannelSize = len("world:::") + 3*channel.MaxIDBytes
	maxMessageSize = 16 * 1024
)

// Subject is the tenant-scoped identity returned by a trusted verifier.
// Subject 是可信验证器返回的租户范围内身份。
type Subject struct {
	TenantID  string
	UserID    string
	ExpiresAt time.Time
}

// Authenticate verifies the credential, including expiry, before returning the identity.
// Authenticate 返回身份前须验证凭证，包括其有效期。
type Authenticate func(ctx context.Context, token string) (Subject, error)

// AuthorizeSubscribe checks fresh server policy for the subject and canonical channel key.
// AuthorizeSubscribe 按当前服务端策略校验该身份能否订阅指定规范频道键。
type AuthorizeSubscribe func(ctx context.Context, subject Subject, key channel.WorldChannelKey) error

// AuthorizeTypedSubscribe checks current authority for an exact typed route.
// AuthorizeTypedSubscribe 校验确切类型化频道路由的当前权威授权。
type AuthorizeTypedSubscribe func(ctx context.Context, subject Subject, key channel.RoutingKey) error

// BrokerAttachment installs a broker before the node starts and returns its release function.
// BrokerAttachment 在节点启动前安装消息中间件，并返回其资源释放函数。
// Attachment must not change auth handlers or start the node.
// 绑定函数不得更改身份验证处理器或启动节点。
type BrokerAttachment func(*upstream.Node) (release func(), err error)

// DiagnosticRecorder accepts typed events without blocking, even when full or off.
// DiagnosticRecorder 非阻塞地接收类型化事件，即使队列已满或日志关闭。
// It must be safe for concurrent callbacks.
// 记录器必须支持并发回调。
// The process owns the recorder and its lifetime.
// 记录器及其生命周期由进程管理。
type DiagnosticRecorder interface {
	TryLog(logging.Event)
}

// ProtectedWorldConfig binds one sealed session authority and an explicit world policy.
// ProtectedWorldConfig 绑定一个密封会话权威方与显式世界策略。
// It cannot be combined with legacy credentials or typed route policies.
// 不能与旧凭据或类型化路由策略混用。
type ProtectedWorldConfig struct {
	// Bind must verify the supplied bearer, never reuse another connection's reference.
	// Bind 必须校验输入凭据，绝不复用另一连接的引用。
	Bind      func(context.Context, string) (identity.SessionReference, error)
	Authorize func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error
}

// Config contains trusted policy hooks and optional process-owned broker wiring.
// Config 包含可信策略回调及可选的进程自主管理的中间件绑定。
// Each nil subscription hook denies its own namespace; nil AttachBroker uses the in-memory broker.
// 未设置某个订阅授权时拒绝其命名空间内的订阅；未设置 AttachBroker 时使用内存中间件。
type Config struct {
	OperationBudget             *OperationBudgetConfig
	ProtectedWorld              *ProtectedWorldConfig
	TradeHistory                *TradeHistoryConfig
	TradeV2Route                channel.RoutingKey
	Authenticate                Authenticate
	AuthorizeSubscribe          AuthorizeSubscribe
	AuthorizeTradeSubscribe     AuthorizeTypedSubscribe
	AuthorizeAllianceSubscribe  AuthorizeTypedSubscribe
	AuthorizeGuildSubscribe     AuthorizeTypedSubscribe
	AuthorizePartySubscribe     AuthorizeTypedSubscribe
	AuthorizeRaidSubscribe      AuthorizeTypedSubscribe
	AuthorizeMapSubscribe       AuthorizeTypedSubscribe
	AuthorizeProximitySubscribe AuthorizeTypedSubscribe
	AuthorizeSystemSubscribe    AuthorizeTypedSubscribe
	AttachBroker                BrokerAttachment
	Diagnostics                 DiagnosticRecorder // Nil disables these diagnostics. 空值禁用这些诊断。
}

// Adapter owns the Centrifuge node and any attached broker resources.
// Adapter 管理 Centrifuge 节点及已绑定的中间件资源。
type Adapter struct {
	node           *upstream.Node
	tradeEnabled   bool
	systemEnabled  bool
	tradeHistory   TradeHistoryConfig
	tradeV2Route   channel.RoutingKey
	protectedWorld bool
	handler        http.Handler
	release        func()
	draining       atomic.Bool
	stopOnce       sync.Once
	done           chan struct{}
	stopErr        error
}

var errDraining = errors.New("centrifuge: transport shutting down")

type subjectKey struct{}

type connectionSubject struct {
	subject   Subject
	reference identity.SessionReference
}

// New starts an authorized transport with its selected broker or returns a startup error.
// New 使用所选中间件启动受授权保护的传输；启动失败时返回错误。
func New(cfg Config) (*Adapter, error) {
	if err := validateTradeV2(cfg); err != nil {
		return nil, err
	}
	if err := validateTradeHistory(cfg); err != nil {
		return nil, err
	}
	var budgetConfig *OperationBudgetConfig
	if budget := cfg.OperationBudget; budget != nil {
		if !budget.Valid() || cfg.ProtectedWorld != nil ||
			budget.TradeHistory != (OperationLimit{}) && cfg.TradeHistory == nil {
			return nil, errors.New("centrifuge: invalid local operation budget")
		}
		copy := *budget
		budgetConfig = &copy
	}
	var tradeHistory TradeHistoryConfig
	if cfg.TradeHistory != nil {
		tradeHistory = *cfg.TradeHistory
	}
	var protected ProtectedWorldConfig
	if cfg.ProtectedWorld != nil {
		protected = *cfg.ProtectedWorld
		if protected.Bind == nil || protected.Authorize == nil || cfg.Authenticate != nil ||
			cfg.AuthorizeSubscribe != nil || cfg.AuthorizeTradeSubscribe != nil || cfg.AuthorizeAllianceSubscribe != nil ||
			cfg.AuthorizeGuildSubscribe != nil || cfg.AuthorizePartySubscribe != nil || cfg.AuthorizeRaidSubscribe != nil ||
			cfg.AuthorizeMapSubscribe != nil || cfg.AuthorizeProximitySubscribe != nil || cfg.AuthorizeSystemSubscribe != nil || cfg.AttachBroker != nil {
			return nil, errors.New("centrifuge: protected world authentication requires exclusive configuration")
		}
	} else if cfg.Authenticate == nil {
		return nil, errors.New("centrifuge: authentication callback is required")
	}
	node, err := upstream.New(upstream.Config{
		ClientQueueMaxSize: 64 * 1024,
		ClientChannelLimit: 32,
		ChannelMaxLength:   maxChannelSize,
	})
	if err != nil {
		return nil, err
	}
	var release func()
	if cfg.AttachBroker != nil {
		release, err = cfg.AttachBroker(node)
		if err != nil {
			if release != nil {
				release()
			}
			return nil, err
		}
		if release == nil {
			return nil, errors.New("centrifuge: attached broker did not provide a release function")
		}
	}
	node.OnConnecting(func(ctx context.Context, event upstream.ConnectEvent) (upstream.ConnectReply, error) {
		if event.Token == "" {
			recordAdmission(cfg.Diagnostics, false)
			return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
		}
		verifyCtx, cancel := context.WithTimeout(ctx, policyTimeout)
		defer cancel()
		connected, err := authenticateConnection(verifyCtx, cfg.Authenticate, protected, event.Token)
		subject := connected.subject
		if err != nil || verifyCtx.Err() != nil || !validSubject(subject, time.Now()) {
			recordAdmission(cfg.Diagnostics, false)
			return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
		}
		recordAdmission(cfg.Diagnostics, true)
		return upstream.ConnectReply{
			Context: context.WithValue(ctx, subjectKey{}, connected),
			Credentials: &upstream.Credentials{
				UserID:   namespacedUserID(subject),
				ExpireAt: subject.ExpiresAt.Unix(),
			},
		}, nil
	})
	node.OnConnect(func(client *upstream.Client) {
		connected, verified := client.Context().Value(subjectKey{}).(connectionSubject)
		subject := connected.subject
		var subscribeBudget, historyBudget *operationBucket
		if verified && budgetConfig != nil {
			budget := newConnectionOperationBudget(budgetConfig)
			if budget.subscribe.limit.Rate != 0 {
				subscribeBudget = &budget.subscribe
			}
			if budget.history.limit.Rate != 0 {
				historyBudget = &budget.history
			}
		}
		client.OnSubscribe(func(event upstream.SubscribeEvent, reply upstream.SubscribeCallback) {
			if !verified || !validSubject(subject, time.Now()) {
				recordAdmission(cfg.Diagnostics, false)
				reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
				return
			}
			policyCtx, cancel := context.WithTimeout(client.Context(), policyTimeout)
			defer cancel()
			var err error
			if protected.Bind != nil {
				err = authorizeProtectedWorld(policyCtx, protected, connected.reference, event)
			} else {
				err = authorizeStream(policyCtx, cfg, subject, event)
			}
			if err != nil || policyCtx.Err() != nil || !validSubject(subject, time.Now()) {
				recordAdmission(cfg.Diagnostics, false)
				reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
				return
			}
			if subscribeBudget != nil {
				allowed := subscribeBudget.take(time.Now)
				if policyCtx.Err() != nil || !validSubject(subject, time.Now()) {
					recordAdmission(cfg.Diagnostics, false)
					reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
					return
				}
				if !allowed {
					recordOperationBudget(cfg.Diagnostics)
					reply(upstream.SubscribeReply{}, upstream.ErrorTooManyRequests)
					return
				}
			}
			recordAdmission(cfg.Diagnostics, true)
			reply(tradeV2Reply(cfg.TradeV2Route, event.Channel), nil)
		})
		if tradeHistory.Authorize != nil {
			client.OnHistory(func(event upstream.HistoryEvent, reply upstream.HistoryCallback) {
				if !verified {
					recordAdmission(cfg.Diagnostics, false)
					reply(upstream.HistoryReply{}, upstream.ErrorPermissionDenied)
					return
				}
				ctx, cancel := context.WithTimeout(client.Context(), policyTimeout)
				defer cancel()
				result, err := readTradeHistory(ctx, tradeHistory, subject, event, historyBudget, func(topic string, filter upstream.HistoryFilter) (upstream.HistoryResult, error) {
					return node.History(topic, upstream.WithHistoryFilter(filter))
				})
				switch {
				case errors.Is(err, upstream.ErrorTooManyRequests):
					recordOperationBudget(cfg.Diagnostics)
				case cfg.Diagnostics != nil && errors.Is(err, upstream.ErrorInternal):
					cfg.Diagnostics.TryLog(logging.Event{Module: logging.Realtime, Code: logging.DependencyUnavailable, Reason: logging.DependencyFailed})
				default:
					recordAdmission(cfg.Diagnostics, err == nil)
				}
				reply(result, err)
			})
		}
		client.OnPublish(func(_ upstream.PublishEvent, reply upstream.PublishCallback) {
			reply(upstream.PublishReply{}, upstream.ErrorPermissionDenied)
		})
	})
	if err := node.Run(); err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), policyTimeout)
		defer cancel()
		stopErr := node.Shutdown(ctx)
		if release != nil {
			release()
		}
		return nil, errors.Join(err, stopErr)
	}
	return &Adapter{
		node:           node,
		tradeEnabled:   cfg.AuthorizeTradeSubscribe != nil,
		systemEnabled:  cfg.AuthorizeSystemSubscribe != nil,
		tradeHistory:   tradeHistory,
		tradeV2Route:   cfg.TradeV2Route,
		protectedWorld: protected.Bind != nil,
		release:        release,
		done:           make(chan struct{}),
		handler: upstream.NewWebsocketHandler(node, upstream.WebsocketConfig{
			MessageSizeLimit: maxMessageSize,
		}),
	}, nil
}

// recordAdmission reports only the adapter policy result, not native connection or delivery success.
// recordAdmission 仅报告适配器策略结果，不代表原生连接或消息投递成功。
func recordAdmission(recorder DiagnosticRecorder, allowed bool) {
	if recorder == nil {
		return
	}
	event := logging.Event{Module: logging.Realtime, Code: logging.RequestRejected, Reason: logging.NotAllowed}
	if allowed {
		event = logging.Event{Module: logging.Realtime, Code: logging.WorkCompleted}
	}
	recorder.TryLog(event)
}

// ServeHTTP handles the WebSocket upgrade with the upstream same-origin check.
// ServeHTTP 使用上游同源检查处理 WebSocket 升级。
func (a *Adapter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		http.Error(w, "realtime shutting down", http.StatusServiceUnavailable)
		return
	}
	a.handler.ServeHTTP(w, r)
}

func authenticateConnection(ctx context.Context, legacy Authenticate, protected ProtectedWorldConfig, raw string) (connectionSubject, error) {
	if protected.Bind == nil {
		subject, err := legacy(ctx, raw)
		return connectionSubject{subject: subject}, err
	}
	ref, err := protected.Bind(ctx, raw)
	active, sealed := ref.Initial()
	deadline, bounded := ctx.Deadline()
	if err != nil || !sealed || !bounded || !time.Now().Before(deadline) {
		return connectionSubject{}, upstream.ErrorPermissionDenied
	}
	return connectionSubject{reference: ref, subject: Subject{TenantID: active.Actor.Tenant.String(),
		UserID: active.Actor.Character.String(), ExpiresAt: active.ExpiresAt}}, nil
}

func authorizeProtectedWorld(ctx context.Context, protected ProtectedWorldConfig, ref identity.SessionReference, e upstream.SubscribeEvent) error {
	if e.Type != upstream.SubscriptionTypeStream || e.Positioned || e.Recoverable || e.JoinLeave {
		return upstream.ErrorPermissionDenied
	}
	key, err := parseWorldTopic(e.Channel)
	initial, sealed := ref.Initial()
	if err != nil || !sealed || key.Tenant() != initial.Actor.Tenant || key.World() != initial.Actor.World {
		return upstream.ErrorPermissionDenied
	}
	active, err := ref.Revalidate(ctx)
	if err != nil || protected.Authorize(ctx, active.Actor, key) != nil {
		return upstream.ErrorPermissionDenied
	}
	deadline, bounded := ctx.Deadline()
	now := time.Now()
	if !bounded || !now.Before(deadline) || !now.Before(active.ExpiresAt) {
		return upstream.ErrorPermissionDenied
	}
	return nil
}

// authorizeStream selects an exact wire namespace, then asks its own authority.
// authorizeStream 选择确切的传输命名空间，再请求对应的权威授权。
func authorizeStream(ctx context.Context, cfg Config, subject Subject, e upstream.SubscribeEvent) error {
	namespace, _, _ := strings.Cut(e.Channel, ":")
	switch namespace {
	case "world":
		key, err := parseWorldTopic(e.Channel)
		if cfg.AuthorizeSubscribe == nil || err != nil || key.Tenant().String() != subject.TenantID {
			return upstream.ErrorPermissionDenied
		}
		return cfg.AuthorizeSubscribe(ctx, subject, key)
	case "v1":
		key, err := parseTypedTopic(e.Channel)
		if err != nil || key.Scope().Tenant().String() != subject.TenantID ||
			e.Type != upstream.SubscriptionTypeStream || e.Positioned || e.Recoverable || e.JoinLeave {
			return upstream.ErrorPermissionDenied
		}
		// Native options stay zero; namespace selects a policy hook, never a grant.
		// 原生选项保持为零；命名空间只选择策略回调，从不授予权限。
		switch key.Kind() {
		case channel.KindTrade:
			if cfg.AuthorizeTradeSubscribe != nil && acceptsTradeV2Offer(cfg.TradeV2Route, key, e.Data) {
				return cfg.AuthorizeTradeSubscribe(ctx, subject, key)
			}
		case channel.KindAlliance:
			if cfg.AuthorizeAllianceSubscribe != nil {
				return cfg.AuthorizeAllianceSubscribe(ctx, subject, key)
			}
		case channel.KindGuild:
			if cfg.AuthorizeGuildSubscribe != nil {
				return cfg.AuthorizeGuildSubscribe(ctx, subject, key)
			}
		case channel.KindParty:
			if cfg.AuthorizePartySubscribe != nil {
				return cfg.AuthorizePartySubscribe(ctx, subject, key)
			}
		case channel.KindRaid:
			if cfg.AuthorizeRaidSubscribe != nil {
				return cfg.AuthorizeRaidSubscribe(ctx, subject, key)
			}
		case channel.KindMap:
			if cfg.AuthorizeMapSubscribe != nil {
				return cfg.AuthorizeMapSubscribe(ctx, subject, key)
			}
		case channel.KindProximity:
			if cfg.AuthorizeProximitySubscribe != nil {
				return cfg.AuthorizeProximitySubscribe(ctx, subject, key)
			}
		case channel.KindSystem:
			if cfg.AuthorizeSystemSubscribe != nil {
				return cfg.AuthorizeSystemSubscribe(ctx, subject, key)
			}
		}
		return upstream.ErrorPermissionDenied
	default:
		return upstream.ErrorPermissionDenied
	}
}

// Publish emits validated JSON from server code; client commands cannot call this path.
// Publish 由服务端代码投递已校验的 JSON；客户端命令无法调用此入口。
func (a *Adapter) Publish(ctx context.Context, key channel.WorldChannelKey, payload []byte) error {
	// Fresh admission is not an active delivery fence; protected fanout stays disabled.
	// 实时准入不是已建立会话的投递栅栏；受保护扇出保持禁用。
	if a.protectedWorld {
		return errors.New("centrifuge: protected publication unavailable")
	}
	topic, err := WorldTopic(key)
	return a.publishJSON(ctx, topic, err, payload)
}

// PublishTrade publishes from previously authorized server code, never from a client.
// PublishTrade 仅由已授权的服务端代码发布，客户端不能调用。
func (a *Adapter) PublishTrade(ctx context.Context, key channel.RoutingKey, payload []byte) error {
	topic, err := TradeTopic(key)
	if !a.tradeEnabled || (a.tradeV2Route != (channel.RoutingKey{}) && a.tradeV2Route != key) {
		err = upstream.ErrorPermissionDenied
	}
	if err == nil && key == a.tradeHistory.Route {
		return a.publishJSON(ctx, topic, nil, payload, upstream.WithHistory(a.tradeHistory.Size, a.tradeHistory.TTL))
	}
	return a.publishJSON(ctx, topic, err, payload)
}

// PublishSystem forwards the trusted application's original System frame without history.
// PublishSystem 按原样转发可信应用的系统帧，不保留历史。
func (a *Adapter) PublishSystem(ctx context.Context, key channel.RoutingKey, payload []byte) error {
	if !a.systemEnabled || !key.Valid() || key.Kind() != channel.KindSystem {
		return upstream.ErrorPermissionDenied
	}
	scope := key.Scope()
	topic := "v1:sy:" + scope.Tenant().String() + ":" + scope.World().String() + ":" + key.ID().String()
	return a.publishJSON(ctx, topic, nil, payload)
}

func (a *Adapter) publishJSON(ctx context.Context, topic string, topicErr error, payload []byte, opts ...upstream.PublishOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.draining.Load() {
		return errDraining
	}
	if topicErr != nil || len(payload) > maxMessageSize || !json.Valid(payload) {
		return errors.New("centrifuge: invalid channel or JSON publication")
	}
	_, err := a.node.Publish(topic, payload, opts...)
	return err
}

// Shutdown stops the node and closes its connections.
// Shutdown 停止节点并关闭其连接。
func (a *Adapter) Shutdown(ctx context.Context) error {
	a.stopOnce.Do(func() {
		a.draining.Store(true)
		go func() {
			defer close(a.done)
			if a.release != nil {
				defer a.release()
			}
			a.stopErr = a.node.Shutdown(ctx)
		}()
	})
	select {
	case <-a.done:
		return a.stopErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func validSubject(subject Subject, now time.Time) bool {
	_, tenantErr := channel.ParseTenantID(subject.TenantID)
	return tenantErr == nil && strings.TrimSpace(subject.UserID) != "" && len(subject.UserID) <= channel.MaxIDBytes &&
		subject.ExpiresAt.Unix() > now.Unix()
}

func namespacedUserID(subject Subject) string {
	raw := base64.RawURLEncoding
	return raw.EncodeToString([]byte(subject.TenantID)) + "." + raw.EncodeToString([]byte(subject.UserID))
}

// WorldTopic returns the canonical wire topic for a fully qualified world channel.
// WorldTopic 返回完整限定的世界频道的规范传输主题。
func WorldTopic(key channel.WorldChannelKey) (string, error) {
	if !key.Valid() {
		return "", channel.ErrInvalidID
	}
	return "world:" + key.Tenant().String() + ":" + key.World().String() + ":" + key.Channel().String(), nil
}

func parseWorldTopic(topic string) (channel.WorldChannelKey, error) {
	if len(topic) > maxChannelSize {
		return channel.WorldChannelKey{}, channel.ErrInvalidID
	}
	parts := strings.SplitN(topic, ":", 4)
	if len(parts) != 4 || parts[0] != "world" {
		return channel.WorldChannelKey{}, channel.ErrInvalidID
	}
	tenant, err := channel.ParseTenantID(parts[1])
	if err != nil {
		return channel.WorldChannelKey{}, err
	}
	world, err := channel.ParseWorldID(parts[2])
	if err != nil {
		return channel.WorldChannelKey{}, err
	}
	id, err := channel.ParseChannelID(parts[3])
	if err != nil {
		return channel.WorldChannelKey{}, err
	}
	return channel.NewWorldChannelKey(tenant, world, id)
}

// TradeTopic encodes only an exact world-scoped Trade route in a disjoint namespace.
// TradeTopic 仅将确切且限于单个世界的交易路由编码到独立命名空间。
func TradeTopic(key channel.RoutingKey) (string, error) {
	if !key.Valid() || key.Kind() != channel.KindTrade {
		return "", channel.ErrInvalidID
	}
	scope := key.Scope()
	return "v1:tr:" + scope.Tenant().String() + ":" + scope.World().String() + ":" + key.ID().String(), nil
}

func parseTypedTopic(topic string) (channel.RoutingKey, error) {
	invalid := channel.RoutingKey{}
	if len(topic) > maxChannelSize {
		return invalid, channel.ErrInvalidID
	}
	parts := strings.SplitN(topic, ":", 5)
	if len(parts) != 5 || parts[0] != "v1" {
		return invalid, channel.ErrInvalidID
	}
	var kind channel.ChannelKind
	switch parts[1] {
	case "tr":
		kind = channel.KindTrade
	case "al":
		kind = channel.KindAlliance
	case "gu":
		kind = channel.KindGuild
	case "pa":
		kind = channel.KindParty
	case "ra":
		kind = channel.KindRaid
	case "mp":
		kind = channel.KindMap
	case "px":
		kind = channel.KindProximity
	case "sy":
		kind = channel.KindSystem
	default:
		return invalid, channel.ErrInvalidID
	}
	tenant, err := channel.ParseTenantID(parts[2])
	if err != nil {
		return invalid, err
	}
	world, err := channel.ParseWorldID(parts[3])
	if err != nil {
		return invalid, err
	}
	id, err := channel.ParseChannelID(parts[4])
	if err != nil {
		return invalid, err
	}
	scope, ok := channel.NewWorldScope(tenant, world)
	if !ok {
		return invalid, channel.ErrInvalidID
	}
	key, ok := channel.NewRoutingKey(kind, scope, id)
	if !ok {
		return invalid, channel.ErrInvalidID
	}
	return key, nil
}

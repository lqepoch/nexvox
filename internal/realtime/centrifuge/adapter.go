// Package centrifuge adapts the upstream realtime transport to server-owned policy.
// Package centrifuge 将上游实时传输接入服务端策略。
package centrifuge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/centrifugal/protocol"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/app/rosterstatus"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
	"github.com/prometheus/client_golang/prometheus"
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
	// Admit leases the serving owner through protected synchronous authorization.
	// Admit 为受保护的同步授权持有服务所有者租约。
	Admit func() (owner context.Context, complete func(), accepted bool)
	// Bind must verify the supplied bearer, never reuse another connection's reference.
	// Bind 必须校验输入凭据，绝不复用另一连接的引用。
	Bind      func(context.Context, string) (identity.SessionReference, error)
	Authorize func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error
	// LocalRegistry optionally uses the same owner as authoritative generation revocation.
	// LocalRegistry 可选地使用与权威代次撤销相同的所有者。
	LocalRegistry *sessionregistry.Registry
	// Audience opts an exact protected route into revisioned subscription and write fencing.
	// Audience 为单个确切受保护路由启用版本化订阅与写出栅栏。
	Audience *worldruntime.AudienceOwner
	// LocalBroker is a typed exclusive TLS broker; a generic broker factory is still forbidden.
	// LocalBroker 是类型明确的独占 TLS 中间件，仍禁止通用中间件工厂。
	LocalBroker *valkey.ProtectedLoopback
	// ManagedGatewayBroker binds a separately approved receive-only gateway.
	// ManagedGatewayBroker 绑定单独获准的只接收网关。
	ManagedGatewayBroker *valkey.ProtectedManagedGateway
	// GatewayOriginCheck applies only after the dedicated gateway validates its edge.
	// GatewayOriginCheck 仅在专用网关已验证边缘连接后应用。
	GatewayOriginCheck func(*http.Request) bool
	// OwnedGroup enables explicitly scoped protected groups on an owned runtime.
	// OwnedGroup 在自有运行时启用显式限域的受保护群频道。
	OwnedGroup *OwnedGroup
	// AuthorizeOwnedGroupSend checks the fixed fixture route, separately from subscribing.
	// AuthorizeOwnedGroupSend 核验固定测试群频道的发送权限，与订阅权限分开。
	AuthorizeOwnedGroupSend func(context.Context, identity.ProtectedActor, channel.RoutingKey) error
	// ObserveTimedEventSend returns current send authority and the hard deadline for an event.
	// ObserveTimedEventSend 返回活动的当前发送权威和硬截止时间。
	ObserveTimedEventSend func(context.Context, identity.ProtectedActor, channel.RoutingKey) (channel.GroupMembershipVersion, error)
	// AuthorizeEventRoster checks the viewer and target actors coherently before and after observing them.
	// AuthorizeEventRoster 在观测前后都一致核验查看者和目标主体。
	AuthorizeEventRoster func(context.Context, identity.ProtectedActor, channel.RoutingKey, []identity.UserID) ([]identity.RosterStatusSubject, error)
	// EventActivity is a shared, expiring observation store for confirmed event chat actions.
	// EventActivity 是已确认活动聊天行为的共享限时观测存储。
	EventActivity rosterstatus.Activity

	NativeWorldRecovery *OwnedNativeRecoveryConfig
}

// Config contains trusted policy hooks and optional process-owned broker wiring.
// Config 包含可信策略回调及可选的进程自主管理的中间件绑定。
// Each nil subscription hook denies its own namespace; nil AttachBroker uses the in-memory broker.
// 未设置某个订阅授权时拒绝其命名空间内的订阅；未设置 AttachBroker 时使用内存中间件。
type Config struct {
	OperationBudget    *OperationBudgetConfig
	ProtectedWorld     *ProtectedWorldConfig
	TradeHistory       *TradeHistoryConfig
	TradeV2Route       channel.RoutingKey
	Authenticate       Authenticate
	AuthorizeSubscribe AuthorizeSubscribe
	// TypedSubscriptions registers only explicit v1 typed policies; absent kinds cannot subscribe.
	// TypedSubscriptions 只注册显式 v1 类型授权策略；未配置类型不可订阅。
	TypedSubscriptions map[channel.ChannelKind]AuthorizeTypedSubscribe
	AttachBroker       BrokerAttachment
	Diagnostics        DiagnosticRecorder // Nil disables these diagnostics. 空值禁用这些诊断。
}

// Adapter owns the Centrifuge node and any attached broker resources.
// Adapter 管理 Centrifuge 节点及已绑定的中间件资源。
type Adapter struct {
	node            *upstream.Node
	tradeEnabled    bool
	systemEnabled   bool
	tradeHistory    TradeHistoryConfig
	tradeV2Route    channel.RoutingKey
	protectedWorld  bool
	ownedGroup      *OwnedGroup
	ownedGroupSend  *ProtectedWorldConfig
	eventRoster     *ProtectedWorldConfig
	ownedGroupLog   DiagnosticRecorder
	protectedBroker bool
	audience        *worldruntime.AudienceOwner
	recovery        *ownedNativeRecovery
	connections     *connectionControl
	handler         http.Handler
	release         func()
	draining        atomic.Bool
	stopOnce        sync.Once
	done            chan struct{}
	stopErr         error
}

var errDraining = errors.New("centrifuge: transport shutting down")

type subjectKey struct{}

type connectionSubject struct {
	subject     Subject
	reference   identity.SessionReference
	delivery    *protectedDelivery
	connectedAt time.Time
}

// New starts an authorized transport with its selected broker or returns a startup error.
// New 使用所选中间件启动受授权保护的传输；启动失败时返回错误。
func New(cfg Config) (*Adapter, error) {
	cfg.TypedSubscriptions = maps.Clone(cfg.TypedSubscriptions)
	if !validTypedSubscriptions(cfg.TypedSubscriptions) {
		return nil, errors.New("centrifuge: invalid typed subscription registration")
	}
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
	var recovery *ownedNativeRecovery
	if cfg.ProtectedWorld != nil {
		protected = *cfg.ProtectedWorld
		if protected.Admit == nil || protected.Bind == nil || protected.Authorize == nil || cfg.Authenticate != nil ||
			cfg.AuthorizeSubscribe != nil || len(cfg.TypedSubscriptions) != 0 || cfg.AttachBroker != nil {
			return nil, errors.New("centrifuge: protected world authentication requires exclusive configuration")
		}
		if protected.GatewayOriginCheck != nil && protected.ManagedGatewayBroker == nil {
			return nil, errors.New("centrifuge: managed origin policy requires a managed gateway broker")
		}
		if protected.ManagedGatewayBroker != nil && (protected.LocalBroker != nil || protected.Audience == nil || protected.OwnedGroup != nil ||
			protected.AuthorizeOwnedGroupSend != nil || protected.ObserveTimedEventSend != nil) {
			return nil, errors.New("centrifuge: managed gateway broker requires exclusive receive-only world audience")
		}
		if (protected.AuthorizeOwnedGroupSend != nil || protected.ObserveTimedEventSend != nil) && (protected.OwnedGroup == nil || protected.LocalBroker == nil) {
			return nil, errors.New("centrifuge: owned group publication requires an exact group and explicit broker")
		}
		if protected.ObserveTimedEventSend != nil && (!protected.OwnedGroup.eventScope.Valid() || protected.AuthorizeOwnedGroupSend != nil) {
			return nil, errors.New("centrifuge: timed event publication requires its scoped observer")
		}

		if protected.LocalBroker != nil && protected.Audience == nil && protected.OwnedGroup == nil {
			return nil, errors.New("centrifuge: protected broker requires a route audience")
		}
		if protected.OwnedGroup != nil && (!protected.OwnedGroup.scope().Valid() || protected.LocalRegistry.FreshnessLease() == 0) {
			return nil, errors.New("centrifuge: owned group requires local fixture and freshness registry")
		}
		if protected.OwnedGroup != nil && protected.Audience != nil &&
			(protected.LocalBroker == nil || !protected.Audience.MatchesScope(protected.OwnedGroup.scope())) {
			return nil, errors.New("centrifuge: combined owned routes require one explicit broker and scope")
		}
		if protected.Audience != nil && (protected.LocalRegistry == nil || protected.LocalRegistry.FreshnessLease() == 0) {
			return nil, errors.New("centrifuge: protected audience requires a freshness registry")
		}
		if protected.AuthorizeEventRoster != nil || protected.EventActivity != nil {
			if protected.AuthorizeEventRoster == nil || protected.EventActivity == nil || protected.ObserveTimedEventSend == nil ||
				protected.LocalBroker == nil || protected.OwnedGroup == nil || !protected.OwnedGroup.eventScope.Valid() {
				return nil, errors.New("centrifuge: roster status requires the scoped owned event runtime")
			}
		}

		if option := protected.NativeWorldRecovery; option != nil {
			if protected.LocalBroker == nil || protected.Audience == nil || protected.OwnedGroup != nil || cfg.TradeHistory != nil {
				return nil, errWorldRecoveryFloor
			}
			floors, err := newOwnedWorldRecoveryFloors(protected.Audience, option.Route)
			if err != nil {
				return nil, err
			}
			recovery = &ownedNativeRecovery{floors: floors, policy: protected}
		}
	} else if cfg.Authenticate == nil {
		return nil, errors.New("centrifuge: authentication callback is required")
	}
	nodeConfig := upstream.Config{
		ClientQueueMaxSize: 64 * 1024,
		ClientChannelLimit: 32,
		ChannelMaxLength:   maxChannelSize,
	}
	if protected.Audience != nil {
		nodeConfig.ChannelMaxLength = worldruntime.MaxAudienceTopicBytes
	}
	if recovery != nil {
		nodeConfig.RecoveryMaxPublicationLimit = ownedWorldReplayLimit
		if protected.NativeWorldRecovery.SharedPositionSync {
			configureOwnedWorldPositionSync(&nodeConfig, recovery.floors.route)
		}
	}
	if protected.Audience != nil || protected.OwnedGroup != nil {
		// The pinned transport only retains queue channel metadata with an explicit namespace callback.
		// 锁定的传输实现只有配置显式命名空间回调时才保留队列频道元数据。
		nodeConfig.Metrics = upstream.MetricsConfig{
			RegistererGatherer:       prometheus.NewRegistry(),
			GetChannelNamespaceLabel: func(string) string { return "protected-world" },
		}
	}
	node, err := upstream.New(nodeConfig)
	if err != nil {
		return nil, err
	}
	var release func()
	attach := cfg.AttachBroker
	if protected.LocalBroker != nil {
		attach = protected.LocalBroker.Attach
	} else if protected.ManagedGatewayBroker != nil {
		attach = protected.ManagedGatewayBroker.Attach
	}
	if attach != nil {
		release, err = attach(node)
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
	if protected.Bind != nil {
		node.OnCommandRead(func(client *upstream.Client, event upstream.CommandReadEvent) error {
			if recovery != nil {
				return recovery.command(client, event.Command)
			}
			return rejectUnapprovedProtectedRecovery(event.Command)
		})
		node.OnTransportWrite(func(client *upstream.Client, event upstream.TransportWriteEvent) bool {
			if recovery != nil && !recovery.write(client, event) {
				return false
			}
			if protected.OwnedGroup != nil && event.Channel == "" && event.FrameType == protocol.FrameTypePushPublication {
				return false
			}
			if strings.HasPrefix(event.Channel, timedEventPrefix) && !protected.OwnedGroup.matches(event.Channel) {
				return false
			}

			if protected.OwnedGroup != nil && protected.OwnedGroup.matches(event.Channel) {
				switch event.FrameType {
				case protocol.FrameTypePushPublication:
					connected, _ := client.Context().Value(subjectKey{}).(connectionSubject)
					if connected.delivery == nil || !protectedTransportWrite(client, event) {
						return false
					}
					if !protected.OwnedGroup.deliver(connected.delivery.groupProof(event.Channel), time.Now()) {
						protected.OwnedGroup.fencedWrites.Add(1)
						return false
					}
					return true
				case protocol.FrameTypePushMessage, protocol.FrameTypePushJoin, protocol.FrameTypePushLeave:
					return false
				}
			}
			return protectedAudienceWrite(protected.Audience, event) && protectedTransportWrite(client, event)
		})
	}
	var connections *connectionControl
	if protected.Bind != nil && protected.LocalRegistry != nil && protected.LocalRegistry.FreshnessLease() > 0 &&
		(protected.LocalBroker != nil || protected.ManagedGatewayBroker != nil) {
		connections = newConnectionControl(node, protected.AuthorizeEventRoster != nil)
	}
	node.OnConnecting(func(ctx context.Context, event upstream.ConnectEvent) (upstream.ConnectReply, error) {
		if event.Token == "" {
			recordAdmission(cfg.Diagnostics, false)
			return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
		}
		var owner context.Context
		if protected.Bind != nil {
			var complete func()
			owner, complete = protected.acquire()
			if owner == nil {
				recordAdmission(cfg.Diagnostics, false)
				return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
			}
			defer complete()
		}
		verifyCtx, cancel := context.WithTimeout(ctx, policyTimeout)
		defer cancel()
		connected, err := authenticateConnection(verifyCtx, cfg.Authenticate, protected, event.Token)
		subject := connected.subject
		if err != nil || owner != nil && owner.Err() != nil || verifyCtx.Err() != nil || !validSubject(subject, time.Now()) {
			recordAdmission(cfg.Diagnostics, false)
			return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
		}
		if protected.Bind != nil && protected.LocalRegistry.FreshnessLease() != 0 {
			connected.delivery = &protectedDelivery{}
		}
		var data []byte
		if connections != nil {
			active, sealed := connected.reference.Initial()
			if !sealed || event.ClientID == "" {
				return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
			}
			connected.connectedAt = time.Now().UTC()
			data = connections.connectData(active.Actor, event.ClientID)
		}
		recordAdmission(cfg.Diagnostics, true)
		return upstream.ConnectReply{
			Data:    data,
			Context: context.WithValue(ctx, subjectKey{}, connected),
			Credentials: &upstream.Credentials{
				UserID:   namespacedUserID(subject),
				ExpireAt: subject.ExpiresAt.Unix(),
			},
		}, nil
	})
	node.OnConnect(func(client *upstream.Client) {
		connected, verified := client.Context().Value(subjectKey{}).(connectionSubject)
		var registration *sessionregistry.Registration
		if protected.LocalRegistry != nil {
			if !verified {
				client.Disconnect(upstream.DisconnectInvalidToken)
				return
			}
			registration = registerProtectedClient(client, protected, connected.reference)
			if registration == nil {
				return
			}
			if connected.delivery != nil {
				connected.delivery.registration.Store(registration)
			}
		}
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
		if protected.Bind != nil && protected.OwnedGroup != nil {
			client.OnUnsubscribe(func(event upstream.UnsubscribeEvent) {
				connected.delivery.dropGroupProof(event.Channel)
			})
		}

		client.OnSubscribe(func(event upstream.SubscribeEvent, reply upstream.SubscribeCallback) {
			if registration != nil && !registration.LocallyFresh() {
				recordAdmission(cfg.Diagnostics, false)
				reply(upstream.SubscribeReply{}, upstream.DisconnectInvalidToken)
				return
			}
			if !verified || !validSubject(subject, time.Now()) {
				recordAdmission(cfg.Diagnostics, false)
				reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
				return
			}
			policyCtx, cancel := context.WithTimeout(client.Context(), policyTimeout)
			defer cancel()
			var err error
			var owner context.Context
			var groupProof *ownedGroupProof
			enableRecovery := recovery != nil && recovery.supports(event.Channel)
			if protected.Bind != nil {
				var complete func()
				owner, complete = protected.acquire()
				if owner == nil {
					recordAdmission(cfg.Diagnostics, false)
					reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
					return
				}
				defer complete()
				if protected.OwnedGroup != nil && protected.OwnedGroup.matches(event.Channel) {
					groupProof, err = protected.OwnedGroup.admit(policyCtx, owner, connected.reference, event)
				} else {
					worldEvent := event
					if enableRecovery {
						worldEvent.Positioned, worldEvent.Recoverable = false, false
					}
					err = authorizeProtectedWorld(policyCtx, owner, protected, connected.reference, worldEvent)
				}
			} else {
				err = authorizeStream(policyCtx, cfg, subject, event)
			}
			if owner != nil && owner.Err() != nil || policyCtx.Err() != nil || !validSubject(subject, time.Now()) {
				err = upstream.ErrorPermissionDenied
			}
			if registration != nil && !registration.LocallyFresh() {
				err = upstream.DisconnectInvalidToken
			}
			if err != nil {
				recordAdmission(cfg.Diagnostics, false)
				if owner != nil && err == upstream.DisconnectInvalidToken {
					reply(upstream.SubscribeReply{}, upstream.DisconnectInvalidToken)
				} else {
					reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
				}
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
			if groupProof != nil {
				if connected.delivery == nil || !protected.OwnedGroup.watch(owner, groupProof) ||
					!connected.delivery.saveGroupProof(event.Channel, groupProof) {
					recordAdmission(cfg.Diagnostics, false)
					reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
					return
				}
			}
			recordAdmission(cfg.Diagnostics, true)
			if enableRecovery {
				reply(upstream.SubscribeReply{Options: upstream.SubscribeOptions{EnableRecovery: true, EnablePositioning: true}}, nil)
				return
			}
			reply(tradeV2Reply(cfg.TradeV2Route, event.Channel), nil)
		})
		if recovery != nil {
			historyBudget := &operationBucket{limit: OperationLimit{Rate: 4, Interval: time.Second}}
			client.OnHistory(func(event upstream.HistoryEvent, reply upstream.HistoryCallback) {
				result, err := recovery.history(client, connected, event, historyBudget, func(topic string, filter upstream.HistoryFilter) (upstream.HistoryResult, error) {
					return node.History(topic, upstream.WithHistoryFilter(filter))
				})
				if errors.Is(err, upstream.ErrorTooManyRequests) {
					recordOperationBudget(cfg.Diagnostics)
				} else {
					recordAdmission(cfg.Diagnostics, err == nil)
				}
				reply(result, err)
			})
		} else if tradeHistory.Authorize != nil {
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
	var groupSend *ProtectedWorldConfig
	if protected.AuthorizeOwnedGroupSend != nil || protected.ObserveTimedEventSend != nil {
		groupSend = &protected
	}
	var eventRoster *ProtectedWorldConfig
	if protected.AuthorizeEventRoster != nil {
		eventRoster = &protected
	}

	return &Adapter{
		node:            node,
		tradeEnabled:    cfg.TypedSubscriptions[channel.KindTrade] != nil,
		systemEnabled:   cfg.TypedSubscriptions[channel.KindSystem] != nil,
		tradeHistory:    tradeHistory,
		tradeV2Route:    cfg.TradeV2Route,
		protectedWorld:  protected.Bind != nil,
		ownedGroup:      protected.OwnedGroup,
		ownedGroupSend:  groupSend,
		eventRoster:     eventRoster,
		ownedGroupLog:   cfg.Diagnostics,
		protectedBroker: protected.LocalBroker != nil, audience: protected.Audience, recovery: recovery, connections: connections,
		release: release,
		done:    make(chan struct{}),
		handler: upstream.NewWebsocketHandler(node, upstream.WebsocketConfig{
			CheckOrigin:      protected.GatewayOriginCheck,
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

func (protected ProtectedWorldConfig) acquire() (context.Context, func()) {
	owner, complete, accepted := protected.Admit()
	if !accepted || complete == nil {
		return nil, nil
	}
	if owner == nil || owner.Err() != nil {
		complete()
		return nil, nil
	}
	return owner, complete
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

func authorizeProtectedWorld(ctx, owner context.Context, protected ProtectedWorldConfig, ref identity.SessionReference, e upstream.SubscribeEvent) error {
	if e.Type != upstream.SubscriptionTypeStream || e.Positioned || e.Recoverable || e.JoinLeave {
		return upstream.ErrorPermissionDenied
	}
	var key channel.WorldChannelKey
	var revision uint64
	var err error
	if protected.Audience == nil {
		key, err = parseWorldTopic(e.Channel)
	} else {
		key, revision, err = worldruntime.ParseAudienceTopic(e.Channel)
		if err == nil && protected.Audience.Revision(key) != revision {
			return upstream.ErrorPermissionDenied
		}
	}
	initial, sealed := ref.Initial()
	if err != nil || !sealed || key.Tenant() != initial.Actor.Tenant || key.World() != initial.Actor.World {
		return upstream.ErrorPermissionDenied
	}
	active, err := ref.Revalidate(ctx)
	if errors.Is(err, identity.ErrUnauthenticated) {
		// Only a definitive sealed revalidation denial invalidates this connection.
		// 只有密封会话的明确复核拒绝才使当前连接失效。
		return upstream.DisconnectInvalidToken
	}
	if err != nil || owner.Err() != nil || protected.Authorize(ctx, active.Actor, key) != nil {
		return upstream.ErrorPermissionDenied
	}
	deadline, bounded := ctx.Deadline()
	now := time.Now()
	if !bounded || !now.Before(deadline) || !now.Before(active.ExpiresAt) ||
		(protected.Audience != nil && protected.Audience.Revision(key) != revision) {
		return upstream.ErrorPermissionDenied
	}
	return nil
}

func protectedAudienceWrite(owner *worldruntime.AudienceOwner, event upstream.TransportWriteEvent) bool {
	if owner == nil {
		return true
	}
	switch event.FrameType {
	case protocol.FrameTypePushPublication:
		route, revision, err := worldruntime.ParseAudienceTopic(event.Channel)
		return err == nil && owner.Revision(route) == revision
	case protocol.FrameTypePushMessage, protocol.FrameTypePushJoin, protocol.FrameTypePushLeave:
		return false
	default:
		return true
	}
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
		key, plan, err := decodeTypedRoute(e.Channel)
		if err != nil || key.Scope().Tenant().String() != subject.TenantID ||
			e.Type != upstream.SubscriptionTypeStream || e.Positioned || e.Recoverable || e.JoinLeave {
			return upstream.ErrorPermissionDenied
		}
		// The route only selects the existing authority, never a grant or native option.
		// 路由只选择现有权威，不授予权限，也不启用原生选项。
		authorize := cfg.TypedSubscriptions[plan.kind]
		if authorize == nil || (plan.needsTradeOffer && !acceptsTradeV2Offer(cfg.TradeV2Route, key, e.Data)) {
			return upstream.ErrorPermissionDenied
		}
		return authorize(ctx, subject, key)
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
	topic, err := encodeTypedRoute(key)
	return a.publishJSON(ctx, topic, err, payload)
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

// PublishProtectedAudience is the transport boundary for the trusted known-key owner only.
// PublishProtectedAudience 仅用作可信已知键所有者的传输边界。
func (a *Adapter) PublishProtectedAudience(ctx context.Context, route channel.WorldChannelKey, item message.Envelope) error {
	if a == nil || a.audience == nil {
		return errors.New("centrifuge: no protected audience publisher")
	}
	return a.PublishProtectedAudienceAtRevision(ctx, route, a.audience.Revision(route), item)
}

// PublishProtectedAudienceAtRevision never redirects an already bound item to a newer audience.
// PublishProtectedAudienceAtRevision 不会将已绑定的消息重定向给新版本的接收方。
func (a *Adapter) PublishProtectedAudienceAtRevision(ctx context.Context, route channel.WorldChannelKey, revision uint64, item message.Envelope) error {
	if a == nil || ctx == nil || !a.protectedBroker || a.audience == nil || !route.Valid() || item.ID().String() == "" {
		return errors.New("centrifuge: no protected audience publisher")
	}
	if revision == 0 || revision != a.audience.Revision(route) {
		return errors.New("centrifuge: protected audience unavailable")
	}
	topic, err := worldruntime.AudienceTopic(route, revision)
	if err != nil || a.draining.Load() || ctx.Err() != nil {
		return errors.New("centrifuge: protected audience unavailable")
	}
	body, err := publication.Encode(item)
	if err != nil || len(body) > maxMessageSize || revision != a.audience.Revision(route) ||
		a.draining.Load() || ctx.Err() != nil {
		return errors.New("centrifuge: protected publication unavailable")
	}
	var opts []upstream.PublishOption
	if a.recovery != nil && a.recovery.floors.route == route {
		opts = append(opts, upstream.WithHistory(ownedWorldHistorySize, ownedWorldHistoryTTL))
	}
	_, err = a.node.Publish(topic, body, opts...)
	if err != nil || ctx.Err() != nil {
		return errors.New("centrifuge: protected broker outcome unconfirmed")
	}
	return nil
}

// Shutdown stops the node and closes its connections.
// Shutdown 停止节点并关闭其连接。
func (a *Adapter) Shutdown(ctx context.Context) error {
	a.stopOnce.Do(func() {
		a.draining.Store(true)
		if a.connections != nil {
			a.connections.closed.Store(true)
		}
		go func() {
			defer close(a.done)
			if a.release != nil {
				defer a.release()
			}
			if a.ownedGroup == nil {
				a.stopErr = a.node.Shutdown(ctx)
			} else {
				a.stopErr = errors.Join(a.ownedGroup.stopWatching(ctx), a.node.Shutdown(ctx))
			}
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

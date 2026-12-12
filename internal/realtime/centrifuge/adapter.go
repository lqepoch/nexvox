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

// Config contains trusted policy hooks and optional process-owned broker wiring.
// Config 包含可信策略回调及可选的进程自主管理的中间件绑定。
// Nil Subscribe authorization denies all subscriptions; nil AttachBroker uses the in-memory broker.
// 未设置订阅授权时拒绝所有订阅；未设置 AttachBroker 时使用内存中间件。
type Config struct {
	Authenticate       Authenticate
	AuthorizeSubscribe AuthorizeSubscribe
	AttachBroker       BrokerAttachment
	Diagnostics        DiagnosticRecorder // Nil disables these diagnostics. 空值禁用这些诊断。
}

// Adapter owns the Centrifuge node and any attached broker resources.
// Adapter 管理 Centrifuge 节点及已绑定的中间件资源。
type Adapter struct {
	node     *upstream.Node
	handler  http.Handler
	release  func()
	draining atomic.Bool
	stopOnce sync.Once
	done     chan struct{}
	stopErr  error
}

var errDraining = errors.New("centrifuge: transport shutting down")

type subjectKey struct{}

// New starts an authorized transport with its selected broker or returns a startup error.
// New 使用所选中间件启动受授权保护的传输；启动失败时返回错误。
func New(cfg Config) (*Adapter, error) {
	if cfg.Authenticate == nil {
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
		subject, err := cfg.Authenticate(verifyCtx, event.Token)
		if err != nil || verifyCtx.Err() != nil || !validSubject(subject, time.Now()) {
			recordAdmission(cfg.Diagnostics, false)
			return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
		}
		recordAdmission(cfg.Diagnostics, true)
		return upstream.ConnectReply{
			Context: context.WithValue(ctx, subjectKey{}, subject),
			Credentials: &upstream.Credentials{
				UserID:   namespacedUserID(subject),
				ExpireAt: subject.ExpiresAt.Unix(),
			},
		}, nil
	})
	node.OnConnect(func(client *upstream.Client) {
		subject, verified := client.Context().Value(subjectKey{}).(Subject)
		client.OnSubscribe(func(event upstream.SubscribeEvent, reply upstream.SubscribeCallback) {
			key, err := parseWorldTopic(event.Channel)
			if !verified || cfg.AuthorizeSubscribe == nil || err != nil || key.Tenant().String() != subject.TenantID || !validSubject(subject, time.Now()) {
				recordAdmission(cfg.Diagnostics, false)
				reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
				return
			}
			policyCtx, cancel := context.WithTimeout(client.Context(), policyTimeout)
			defer cancel()
			err = cfg.AuthorizeSubscribe(policyCtx, subject, key)
			if err != nil || policyCtx.Err() != nil || !validSubject(subject, time.Now()) {
				recordAdmission(cfg.Diagnostics, false)
				reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
				return
			}
			recordAdmission(cfg.Diagnostics, true)
			reply(upstream.SubscribeReply{}, nil)
		})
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
		node:    node,
		release: release,
		done:    make(chan struct{}),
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

// Publish emits validated JSON from server code; client commands cannot call this path.
// Publish 由服务端代码投递已校验的 JSON；客户端命令无法调用此入口。
func (a *Adapter) Publish(ctx context.Context, key channel.WorldChannelKey, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.draining.Load() {
		return errDraining
	}
	topic, topicErr := WorldTopic(key)
	if topicErr != nil || len(payload) > maxMessageSize || !json.Valid(payload) {
		return errors.New("centrifuge: invalid channel or JSON publication")
	}
	_, err := a.node.Publish(topic, payload)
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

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
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/lqepoch/nexvox/internal/domain/channel"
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

// Config contains trusted policy hooks. A nil subscription hook denies all subscriptions.
// Config 包含可信策略回调。未设置订阅回调时拒绝所有订阅。
type Config struct {
	Authenticate       Authenticate
	AuthorizeSubscribe AuthorizeSubscribe
}

// Adapter owns an in-memory Centrifuge node and exposes only the authorized transport.
// Adapter 管理内存版 Centrifuge 节点，仅暴露经过授权的传输入口。
type Adapter struct {
	node    *upstream.Node
	handler http.Handler
}

type subjectKey struct{}

// New starts the local transport proof. The caller must shut it down when finished.
// New 启动本地传输验证。调用方使用完毕后必须关闭它。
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
	node.OnConnecting(func(ctx context.Context, event upstream.ConnectEvent) (upstream.ConnectReply, error) {
		if event.Token == "" {
			return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
		}
		verifyCtx, cancel := context.WithTimeout(ctx, policyTimeout)
		defer cancel()
		subject, err := cfg.Authenticate(verifyCtx, event.Token)
		if err != nil || verifyCtx.Err() != nil || !validSubject(subject, time.Now()) {
			return upstream.ConnectReply{}, upstream.ErrorPermissionDenied
		}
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
				reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
				return
			}
			policyCtx, cancel := context.WithTimeout(client.Context(), policyTimeout)
			defer cancel()
			err = cfg.AuthorizeSubscribe(policyCtx, subject, key)
			if err != nil || policyCtx.Err() != nil || !validSubject(subject, time.Now()) {
				reply(upstream.SubscribeReply{}, upstream.ErrorPermissionDenied)
				return
			}
			reply(upstream.SubscribeReply{}, nil)
		})
		client.OnPublish(func(_ upstream.PublishEvent, reply upstream.PublishCallback) {
			reply(upstream.PublishReply{}, upstream.ErrorPermissionDenied)
		})
	})
	if err := node.Run(); err != nil {
		return nil, err
	}
	return &Adapter{
		node: node,
		handler: upstream.NewWebsocketHandler(node, upstream.WebsocketConfig{
			MessageSizeLimit: maxMessageSize,
		}),
	}, nil
}

// ServeHTTP handles the WebSocket upgrade with the upstream same-origin check.
// ServeHTTP 使用上游同源检查处理 WebSocket 升级。
func (a *Adapter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.handler.ServeHTTP(w, r)
}

// Publish emits validated JSON from server code; client commands cannot call this path.
// Publish 由服务端代码投递已校验的 JSON；客户端命令无法调用此入口。
func (a *Adapter) Publish(ctx context.Context, key channel.WorldChannelKey, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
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
	return a.node.Shutdown(ctx)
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

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	tradeRoute = "/v1/tenants/{tenantId}/worlds/{worldId}/trade-channels/{channelId}"

	// TradeBroadcastPath publishes one live message without a durable receipt.
	// TradeBroadcastPath 发布一条实时消息，不提供持久化回执。
	TradeBroadcastPath = tradeRoute + "/broadcasts"

	// TradeCreatePath admits only a scoped management identity.
	// TradeCreatePath 仅允许限定作用域的管理身份。
	TradeCreatePath = tradeRoute + "/create"

	// TradeArchivePath archives an exact known definition revision.
	// TradeArchivePath 归档确切已知版本的频道定义。
	TradeArchivePath = tradeRoute + "/archive"
)

// ErrPublicationUnconfirmed means one attempted publication was not confirmed on time.
// ErrPublicationUnconfirmed 表示一次已尝试的发布未在时限内得到确认。
var ErrPublicationUnconfirmed = errors.New("trade publication unconfirmed")

// TradeManager is resolved by the distinct service-credential verifier.
// TradeManager 由独立的服务凭据验证器解析。
type TradeManager struct {
	Tenant  channel.TenantID
	Subject string
}

// TradeManagerAuthenticator must not accept a player bearer as management authority.
// TradeManagerAuthenticator 不得把玩家凭据视为管理授权。
type TradeManagerAuthenticator interface {
	AuthenticateTradeManager(context.Context, string) (TradeManager, error)
}

// TradeBroadcaster owns exact route admission, quota and the single publish.
// TradeBroadcaster 负责精确路由准入、额度及单次发布。
type TradeBroadcaster interface {
	BroadcastTrade(context.Context, Actor, channel.RoutingKey, string) (message.ID, time.Duration, error)
}

// TradeChannelManager creates and archives scoped Trade definitions.
// TradeChannelManager 创建和归档限定作用域的交易频道定义。
type TradeChannelManager interface {
	CreateTrade(context.Context, TradeManager, channel.RoutingKey, uint64) (uint64, error)
	ArchiveTrade(context.Context, TradeManager, channel.RoutingKey, uint64) (uint64, error)
}

type tradeHandler struct {
	player    Authenticator
	manager   TradeManagerAuthenticator
	dispatch  TradeBroadcaster
	directory TradeChannelManager
	timeout   time.Duration
	log       SendDiagnostics
}

// NewTradeHandler adapts live broadcast and service-only definition commands.
// NewTradeHandler 适配实时广播和仅服务端可用的频道定义命令。
func NewTradeHandler(player Authenticator, manager TradeManagerAuthenticator, dispatch TradeBroadcaster, directory TradeChannelManager, timeout time.Duration, recorder SendDiagnostics) (http.Handler, error) {
	if player == nil || manager == nil || dispatch == nil || directory == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return &tradeHandler{player, manager, dispatch, directory, timeout, recorder}, nil
}

func (h *tradeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		h.writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
		return
	}
	raw, ok := bearer(r.Header.Values("Authorization"))
	if !ok {
		h.writeFailure(w, ErrUnauthenticated)
		return
	}
	key, action, err := parseTradeRoute(r)
	if err != nil {
		h.writeFailure(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	if action == "broadcasts" {
		h.broadcast(ctx, w, r, raw, key)
		return
	}
	h.manage(ctx, w, r, raw, key, action)
}

func (h *tradeHandler) broadcast(ctx context.Context, w http.ResponseWriter, r *http.Request, raw string, key channel.RoutingKey) {
	actor, err := h.player.Authenticate(ctx, raw)
	if !h.tradeIdentity(w, ctx, err, actor.Tenant, actor.Subject, key) {
		return
	}
	// This live path has no idempotent replay promise and cannot accept a key.
	// 此实时路径不承诺幂等重放，因此不能接收幂等键。
	if len(r.Header.Values("Idempotency-Key")) != 0 {
		h.writeFailure(w, ErrInvalidRequest)
		return
	}
	body, err := readBody(w, r)
	if err != nil {
		h.writeFailure(w, err)
		return
	}
	if ctx.Err() != nil {
		h.writeFailure(w, ErrUnavailable)
		return
	}
	id, wait, err := h.dispatch.BroadcastTrade(ctx, actor, key, body)
	switch {
	case errors.Is(err, ErrPublicationUnconfirmed) || ctx.Err() != nil:
		// Never expose the old send handler's retry advice for an uncertain publish.
		// 对结果不明的发布，绝不使用旧发送接口的重试提示。
		h.writeJSON(w, http.StatusServiceUnavailable, publicError{"publication_unconfirmed", "no_retry"})
	case errors.Is(err, ErrRateLimited):
		if wait <= 0 || wait > time.Hour {
			h.writeJSON(w, http.StatusTooManyRequests, publicError{"resource_exhausted", "no_retry"})
			return
		}
		w.Header().Set("Retry-After", strconv.FormatInt(int64((wait+time.Second-1)/time.Second), 10))
		h.writeFailure(w, ErrRateLimited)
	case err != nil:
		h.writeFailure(w, err)
	case id.String() == "":
		h.writeJSON(w, http.StatusServiceUnavailable, publicError{"publication_unconfirmed", "no_retry"})
	default:
		h.writeJSON(w, http.StatusOK, struct {
			MessageID string `json:"message_id"`
			Status    string `json:"status"`
		}{id.String(), "published"})
	}
}

func (h *tradeHandler) manage(ctx context.Context, w http.ResponseWriter, r *http.Request, raw string, key channel.RoutingKey, action string) {
	manager, err := h.manager.AuthenticateTradeManager(ctx, raw)
	if !h.tradeIdentity(w, ctx, err, manager.Tenant, manager.Subject, key) {
		return
	}
	var request struct {
		ExpectedRevision *uint64 `json:"expectedRevision"`
	}
	if len(r.Header.Values("Idempotency-Key")) != 0 || readJSONBody(w, r, 256, &request) != nil || request.ExpectedRevision == nil {
		h.writeFailure(w, ErrInvalidRequest)
		return
	}
	if ctx.Err() != nil {
		h.writeFailure(w, ErrUnavailable)
		return
	}
	var revision uint64
	status, state := http.StatusOK, "archived"
	if action == "create" {
		revision, err = h.directory.CreateTrade(ctx, manager, key, *request.ExpectedRevision)
		status, state = http.StatusCreated, "active"
	} else {
		revision, err = h.directory.ArchiveTrade(ctx, manager, key, *request.ExpectedRevision)
	}
	if ctx.Err() != nil {
		h.writeJSON(w, http.StatusServiceUnavailable, publicError{"definition_unconfirmed", "no_retry"})
		return
	}
	if err != nil || revision == 0 {
		h.writeFailure(w, err)
		return
	}
	h.writeJSON(w, status, struct {
		Revision uint64 `json:"revision"`
		State    string `json:"state"`
	}{revision, state})
}

func (h *tradeHandler) tradeIdentity(w http.ResponseWriter, ctx context.Context, err error, tenant channel.TenantID, subject string, key channel.RoutingKey) bool {
	switch {
	case ctx.Err() != nil:
		h.writeFailure(w, ErrUnavailable)
	case errors.Is(err, ErrUnauthenticated), err == nil && (tenant.String() == "" || strings.TrimSpace(subject) == ""):
		h.writeFailure(w, ErrUnauthenticated)
	case err != nil:
		h.writeFailure(w, ErrUnavailable)
	case tenant != key.Scope().Tenant():
		h.writeFailure(w, ErrNotFound)
	default:
		return true
	}
	return false
}

func (h *tradeHandler) writeFailure(w http.ResponseWriter, err error) {
	recordSendResponse(h.log, writeFailure(w, err))
}

func (h *tradeHandler) writeJSON(w http.ResponseWriter, status int, value any) {
	writeJSON(w, status, value)
	recordSendResponse(h.log, status)
}

func parseTradeRoute(r *http.Request) (channel.RoutingKey, string, error) {
	path := r.URL.Path
	if len(path) > len("/v1/tenants//worlds//trade-channels//broadcasts")+3*channel.MaxIDBytes || path != r.URL.EscapedPath() {
		return channel.RoutingKey{}, "", ErrNotFound
	}
	p := strings.SplitN(path, "/", 10)
	if len(p) != 9 || p[0] != "" || p[1] != "v1" || p[2] != "tenants" || p[4] != "worlds" || p[6] != "trade-channels" {
		return channel.RoutingKey{}, "", ErrNotFound
	}
	switch p[8] {
	case "broadcasts", "create", "archive":
	default:
		return channel.RoutingKey{}, "", ErrNotFound
	}
	t, terr := channel.ParseTenantID(p[3])
	world, werr := channel.ParseWorldID(p[5])
	id, ierr := channel.ParseChannelID(p[7])
	scope, sok := channel.NewWorldScope(t, world)
	key, kok := channel.NewRoutingKey(channel.KindTrade, scope, id)
	if terr != nil || werr != nil || ierr != nil || !sok || !kok || r.URL.RawQuery != "" || r.URL.ForceQuery {
		return channel.RoutingKey{}, "", ErrInvalidRequest
	}
	return key, p[8], nil
}

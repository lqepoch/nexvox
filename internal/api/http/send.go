// Package httpapi adapts the NexVox v1 REST contract to authenticated use cases.
// Package httpapi 将 NexVox v1 REST 契约适配到已认证的用例。
package httpapi

import (
	"context"
	stdjson "encoding/json"
	json "encoding/json/v2"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

const (
	// SendMessagePath is the canonical world-local REST send route.
	// SendMessagePath 是世界内 REST 发消息的规范路由。
	SendMessagePath = "/v1/tenants/{tenantId}/worlds/{worldId}/channels/{channelId}/messages"

	// MaxSendRequestBytes bounds REST JSON before decoding.
	// MaxSendRequestBytes 限制 REST JSON 解码前的字节数。
	MaxSendRequestBytes = 16 * 1024

	// MaxEncodedBodyBytes leaves space for a stable identifier, timestamp, and JSON metadata in a 16 KiB publication.
	// MaxEncodedBodyBytes 为 16 KiB 发布消息的稳定标识、时间戳和 JSON 元数据预留空间。
	// The application publisher still checks its exact final encoding independently.
	// 应用发布方仍须独立校验最终编码的确切大小。
	MaxEncodedBodyBytes = 16*1024 - 256

	maxTokenBytes = 16 * 1024
)

var (
	// ErrInvalidRequest indicates semantic request validation failure.
	// ErrInvalidRequest 表示请求语义校验失败。
	ErrInvalidRequest = errors.New("invalid send request")
	// ErrUnauthenticated indicates missing or invalid credentials.
	// ErrUnauthenticated 表示身份凭据缺失或无效。
	ErrUnauthenticated = errors.New("authentication required")
	// ErrDenied indicates a permission denial that may be revealed to the caller.
	// ErrDenied 表示可以告知调用者的权限拒绝。
	ErrDenied = errors.New("send permission denied")
	// ErrNotFound includes both absent and intentionally concealed destinations.
	// ErrNotFound 同时表示目标不存在和目标被故意隐藏。
	ErrNotFound = errors.New("send destination not found")
	// ErrConflict indicates reuse of an idempotency key for a different canonical request.
	// ErrConflict 表示幂等键被用于不同的规范化请求。
	ErrConflict = errors.New("send idempotency conflict")
	// ErrRateLimited indicates the applicable request budget was depleted.
	// ErrRateLimited 表示适用的请求额度不足。
	ErrRateLimited = errors.New("send rate limited")
	// ErrUnavailable indicates authority or the send use case is temporarily unavailable.
	// ErrUnavailable 表示权威状态或发送用例暂不可用。
	ErrUnavailable = errors.New("send unavailable")
)

// SendRateLimited carries the positive bounded wait for the existing legacy 429 response.
// SendRateLimited 携带现有旧版 429 响应的正值、有界等待时间。
type SendRateLimited struct{ RetryAfter time.Duration }

func (SendRateLimited) Error() string { return ErrRateLimited.Error() }
func (SendRateLimited) Unwrap() error { return ErrRateLimited }

// Actor is a trusted application identity, obtained only from the Authenticator.
// Actor 是可信的应用主体，只能由 Authenticator 提供。
type Actor struct {
	Tenant  channel.TenantID
	Subject string
}

// Authenticator verifies a bearer credential and resolves the local actor and tenant.
// Authenticator 校验 Bearer 凭据并解析本地主体和租户。
type Authenticator interface {
	Authenticate(context.Context, string) (Actor, error)
}

// SendCommand contains a verified actor and the request data, never the bearer credential.
// SendCommand 包含已验证主体和请求数据，不包含 Bearer 凭据。
type SendCommand struct {
	Actor          Actor
	Channel        channel.WorldChannelKey
	IdempotencyKey string
	Body           string
	ReplyTo        message.ID
}

// SendReceipt carries for this caller a stable ID and only witnessed delivery milestones.
// SendReceipt 向调用者提供稳定标识和仅有凭证的投递事件。
type SendReceipt struct {
	ID       message.ID
	Delivery message.Delivery
}

// Sender checks the current route policy and owns acceptance and replay semantics.
// Sender 校验当前路由策略，并负责接收与幂等重放语义。
type Sender interface {
	SendMessage(context.Context, SendCommand) (SendReceipt, error)
}

// SendDiagnostics accepts finite events concurrently without blocking.
// SendDiagnostics 并发接收有限诊断事件，且不得阻塞。
type SendDiagnostics interface {
	TryLog(logging.Event)
}

// SendBinder authenticates a caller and returns a sender bound to that request's authority.
// SendBinder 认证调用方并返回与该请求权威绑定的发送器。
type SendBinder interface {
	BindSend(context.Context, string) (Actor, Sender, error)
}

type bindSend func(context.Context, string) (Actor, Sender, error)

type sendHandler struct {
	bind        bindSend
	timeout     time.Duration
	diagnostics SendDiagnostics
	allowReply  bool
}

// NewSendHandler builds a POST handler. Dependencies must honor the bounded request context.
// NewSendHandler 构造 POST 处理器；依赖必须遵守有时限的请求上下文。
// The host must configure header, body-read, and write timeouts for network serving.
// 若对网络提供服务，宿主须配置请求头、请求体读取及响应写入超时。
func NewSendHandler(auth Authenticator, sender Sender, timeout time.Duration) (http.Handler, error) {
	return NewSendHandlerWithDiagnostics(auth, sender, timeout, nil)
}

// NewSendHandlerWithDiagnostics uses the caller-owned recorder for terminal REST decisions.
// NewSendHandlerWithDiagnostics 使用调用方持有的记录器记录 REST 的最终响应决策。
// A nil recorder disables emission and does not alter the REST contract.
// 记录器为空时关闭日志输出，不改变 REST 契约。
func NewSendHandlerWithDiagnostics(auth Authenticator, sender Sender, timeout time.Duration, recorder SendDiagnostics) (http.Handler, error) {
	if auth == nil || sender == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return &sendHandler{
		bind: func(ctx context.Context, bearer string) (Actor, Sender, error) {
			actor, err := auth.Authenticate(ctx, bearer)
			return actor, sender, err
		},
		timeout: timeout, diagnostics: recorder,
	}, nil
}

// NewBoundSendHandler preserves the v1 POST contract with request-bound authority.
// NewBoundSendHandler 用请求绑定的权威保留 v1 POST 契约。
func NewBoundSendHandler(binder SendBinder, timeout time.Duration, recorder SendDiagnostics, allowReply bool) (http.Handler, error) {
	if binder == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return &sendHandler{bind: binder.BindSend, timeout: timeout, diagnostics: recorder, allowReply: allowReply}, nil
}

func (h *sendHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
		h.recordResponse(http.StatusMethodNotAllowed)
		return
	}
	raw, ok := bearer(r.Header.Values("Authorization"))
	if !ok {
		h.writeFailure(w, ErrUnauthenticated)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	actor, sender, err := h.bind(ctx, raw)
	if ctx.Err() != nil {
		h.writeFailure(w, ErrUnavailable)
		return
	}
	if err != nil {
		if errors.Is(err, ErrUnauthenticated) {
			h.writeFailure(w, ErrUnauthenticated)
		} else {
			h.writeFailure(w, ErrUnavailable)
		}
		return
	}
	if actor.Tenant.String() == "" || strings.TrimSpace(actor.Subject) == "" || sender == nil {
		h.writeFailure(w, ErrUnauthenticated)
		return
	}

	key, err := parseRoute(r)
	if err != nil {
		h.writeFailure(w, err)
		return
	}
	if key.Tenant() != actor.Tenant {
		h.writeFailure(w, ErrNotFound)
		return
	}
	id, ok := idempotencyKey(r.Header.Values("Idempotency-Key"))
	if !ok {
		h.writeFailure(w, ErrInvalidRequest)
		return
	}
	body, reply, err := readSendBody(w, r, h.allowReply)
	if err != nil {
		h.writeFailure(w, err)
		return
	}
	if ctx.Err() != nil {
		h.writeFailure(w, ErrUnavailable)
		return
	}
	receipt, err := sender.SendMessage(ctx, SendCommand{Actor: actor, Channel: key, IdempotencyKey: id, Body: body, ReplyTo: reply})
	// Suppress the late response, not a possible commit. Only a later caller
	// retry with the same logical request and key can recover that receipt.
	// 隐藏迟到的响应，不撤销可能已提交的接收；调用方随后使用相同逻辑请求和键才可恢复回执。
	if ctx.Err() != nil {
		h.writeFailure(w, ErrUnavailable)
		return
	}
	if err != nil {
		var limit SendRateLimited
		if errors.As(err, &limit) {
			if limit.RetryAfter <= 0 || limit.RetryAfter > time.Minute {
				h.writeFailure(w, ErrUnavailable)
				return
			}
			w.Header().Set("Retry-After", strconv.FormatInt(int64((limit.RetryAfter+time.Second-1)/time.Second), 10))
		}
		h.writeFailure(w, err)
		return
	}
	if receipt.ID.String() == "" || !receipt.Delivery.Has(message.Accepted) {
		h.writeFailure(w, nil)
		return
	}
	writeJSON(w, http.StatusAccepted, sendResponse{receipt.ID.String(), milestoneNames(receipt.Delivery)})
	h.recordResponse(http.StatusAccepted)
}

func (h *sendHandler) writeFailure(w http.ResponseWriter, err error) {
	h.recordResponse(writeFailure(w, err))
}

// recordResponse describes the selected reply, not delivery, a successful write, or rollback.
// recordResponse 描述已选定的响应，不代表送达、写入成功或回滚。
func (h *sendHandler) recordResponse(status int) { recordSendResponse(h.diagnostics, status) }

func recordSendResponse(recorder SendDiagnostics, status int) {
	if recorder == nil {
		return
	}
	event := logging.Event{Module: logging.API, Code: logging.RequestRejected}
	switch status {
	case http.StatusAccepted, http.StatusOK, http.StatusCreated:
		event.Code = logging.WorkCompleted
	case http.StatusBadRequest, http.StatusMethodNotAllowed:
		event.Reason = logging.InvalidInput
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		event.Reason = logging.NotAllowed
	case http.StatusConflict:
		event.Reason = logging.Conflict
	case http.StatusTooManyRequests:
		event.Reason = logging.BudgetExceeded
	}
	recorder.TryLog(event)
}

func bearer(values []string) (string, bool) {
	if len(values) != 1 {
		return "", false
	}
	scheme, raw, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || len(raw) == 0 || len(raw) > maxTokenBytes {
		return "", false
	}
	token := strings.TrimRight(raw, "=")
	if token == "" {
		return "", false
	}
	for i := 0; i < len(token); i++ {
		c := token[i]
		switch {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9', strings.ContainsRune("-._~+/", rune(c)):
		default:
			return "", false
		}
	}
	return raw, true
}

func parseRoute(r *http.Request) (channel.WorldChannelKey, error) {
	return parseWorldAction(r, "messages")
}

func parseWorldAction(r *http.Request, action string) (channel.WorldChannelKey, error) {
	path := r.URL.Path
	if len(path) > len("/v1/tenants//worlds//channels//")+len(action)+3*channel.MaxIDBytes ||
		path != r.URL.EscapedPath() {
		return channel.WorldChannelKey{}, ErrNotFound
	}
	segments := strings.SplitN(path, "/", 10)
	if len(segments) != 9 || segments[0] != "" || segments[1] != "v1" ||
		segments[2] != "tenants" || segments[4] != "worlds" || segments[6] != "channels" || segments[8] != action {
		return channel.WorldChannelKey{}, ErrNotFound
	}
	tenant, tenantErr := channel.ParseTenantID(segments[3])
	world, worldErr := channel.ParseWorldID(segments[5])
	id, channelErr := channel.ParseChannelID(segments[7])
	if tenantErr != nil || worldErr != nil || channelErr != nil || r.URL.RawQuery != "" || r.URL.ForceQuery {
		return channel.WorldChannelKey{}, ErrInvalidRequest
	}
	return channel.NewWorldChannelKey(tenant, world, id)
}

func idempotencyKey(values []string) (string, bool) {
	if len(values) != 1 {
		return "", false
	}
	// Reuse the persistence boundary's exact opaque-ID grammar without rewriting bytes.
	// 复用持久化边界的不透明标识格式，不改写原始字节。
	key, err := message.ParseID(values[0])
	return key.String(), err == nil
}

func readBody(w http.ResponseWriter, r *http.Request) (string, error) {
	var payload struct {
		Body *string `json:"body"`
	}
	if err := readJSONBody(w, r, MaxSendRequestBytes, &payload); err != nil || payload.Body == nil {
		return "", ErrInvalidRequest
	}
	encoded, err := stdjson.Marshal(*payload.Body)
	if err != nil || len(encoded) > MaxEncodedBodyBytes {
		return "", ErrInvalidRequest
	}
	return *payload.Body, nil
}

func readSendBody(w http.ResponseWriter, r *http.Request, allowReply bool) (string, message.ID, error) {
	if !allowReply {
		body, err := readBody(w, r)
		return body, message.ID{}, err
	}
	var payload struct {
		Body    *string            `json:"body"`
		ReplyTo stdjson.RawMessage `json:"replyTo"`
	}
	if err := readJSONBody(w, r, MaxSendRequestBytes, &payload); err != nil || payload.Body == nil {
		return "", message.ID{}, ErrInvalidRequest
	}
	encoded, err := stdjson.Marshal(*payload.Body)
	if err != nil || len(encoded) > MaxEncodedBodyBytes {
		return "", message.ID{}, ErrInvalidRequest
	}
	if len(payload.ReplyTo) == 0 {
		return *payload.Body, message.ID{}, nil
	}
	var target string
	if err := stdjson.Unmarshal(payload.ReplyTo, &target); err != nil {
		return "", message.ID{}, ErrInvalidRequest
	}
	reply, err := message.ParseID(target)
	if err != nil {
		return "", message.ID{}, ErrInvalidRequest
	}
	return *payload.Body, reply, nil
}

func readJSONBody(w http.ResponseWriter, r *http.Request, limit int64, target any) error {
	types := r.Header.Values("Content-Type")
	encodings := r.Header.Values("Content-Encoding")
	if len(types) != 1 || len(encodings) > 1 ||
		(len(encodings) == 1 && !strings.EqualFold(encodings[0], "identity")) {
		return ErrInvalidRequest
	}
	media, params, err := mime.ParseMediaType(types[0])
	if err != nil || media != "application/json" ||
		(params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8")) ||
		r.ContentLength > limit || r.Body == nil {
		return ErrInvalidRequest
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		return ErrInvalidRequest
	}
	if json.Unmarshal(raw, target, json.RejectUnknownMembers(true)) != nil {
		return ErrInvalidRequest
	}
	return nil
}

type sendResponse struct {
	MessageID  string   `json:"messageId"`
	Milestones []string `json:"milestones"`
}

type publicError struct {
	Reason string `json:"reason"`
	Retry  string `json:"retry"`
}

func milestoneNames(delivery message.Delivery) []string {
	names := [...]string{
		"DELIVERY_MILESTONE_ACCEPTED", "DELIVERY_MILESTONE_PERSISTED",
		"DELIVERY_MILESTONE_PUBLISHED", "DELIVERY_MILESTONE_DELIVERED", "DELIVERY_MILESTONE_READ",
	}
	out := make([]string, 0, len(names))
	for i, name := range names {
		if delivery.Has(message.Milestone(i + 1)) {
			out = append(out, name)
		}
	}
	return out
}

func writeFailure(w http.ResponseWriter, err error) int {
	code, response := http.StatusInternalServerError, publicError{"internal", "no_retry"}
	switch {
	case errors.Is(err, ErrInvalidRequest):
		code, response.Reason = http.StatusBadRequest, "invalid_request"
	case errors.Is(err, ErrUnauthenticated):
		code, response.Reason = http.StatusUnauthorized, "unauthenticated"
		w.Header().Set("WWW-Authenticate", "Bearer")
	case errors.Is(err, ErrDenied):
		code, response.Reason = http.StatusForbidden, "permission_denied"
	case errors.Is(err, ErrNotFound):
		code, response.Reason = http.StatusNotFound, "not_found"
	case errors.Is(err, ErrConflict):
		code, response.Reason = http.StatusConflict, "conflict"
	case errors.Is(err, ErrRateLimited):
		code, response = http.StatusTooManyRequests, publicError{"resource_exhausted", "retry_with_hint"}
	case errors.Is(err, ErrUnavailable), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		code, response = http.StatusServiceUnavailable, publicError{"unavailable", "retry_with_backoff"}
	}
	writeJSON(w, code, response)
	return code
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = stdjson.NewEncoder(w).Encode(value)
}

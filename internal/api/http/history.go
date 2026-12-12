package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	// ListMessagesPath is the canonical GET route for world-local history.
	// ListMessagesPath 是世界内历史记录的规范 GET 路由。
	ListMessagesPath = SendMessagePath

	maxCursorBytes      = 2048
	maxHistoryQuerySize = 8 * 1024
	maxHistoryPageSize  = 1000
)

// HistoryConfig sets the default page size, absolute per-request cap, and dependency time budget.
// HistoryConfig 设置默认分页大小、单次请求上限和依赖调用时限。
type HistoryConfig struct {
	// OnlyRoute optionally conceals all other routes before inspecting the query.
	// OnlyRoute 可选地在检查查询前隐藏所有其他路由。
	OnlyRoute channel.WorldChannelKey
	// LocalTimeWindow enables canonical time filters only on one explicitly local route.
	// LocalTimeWindow 仅在一条明确的本地路由上启用规范时间过滤。
	LocalTimeWindow bool
	DefaultPageSize uint32
	MaxPageSize     uint32
	Timeout         time.Duration
}

// HistoryQuery carries the verified actor and route for reauthorization on every page.
// HistoryQuery 携带已验证主体及路由，供每页重新授权。
type HistoryQuery struct {
	Actor         Actor
	Channel       channel.WorldChannelKey
	PageSize      uint32
	PageToken     string
	From, Through time.Time
}

// HistoryPage contains only durable or retained messages approved for this caller.
// HistoryPage 只包含获准向当前调用者显示的持久化或留存消息。
type HistoryPage struct {
	Messages      []message.Envelope
	NextPageToken string
}

// Historian verifies current history visibility and actor, route, and query binding for every cursor.
// Historian 对每个游标核验当前历史可见性以及主体、路由和查询绑定。
// An absent or concealed route must be resolved as ErrNotFound without exposing whether its cursor could be valid.
// 路由不存在或被隐藏时必须返回 ErrNotFound，不公开其游标能否有效。
// Implementations must honor cancellation and return only already-approved, immutable page data.
// 实现必须响应取消，并且只返回已经过授权的不可变分页数据。
type Historian interface {
	ListMessages(context.Context, HistoryQuery) (HistoryPage, error)
}

type historyHandler struct {
	auth    Authenticator
	history Historian
	config  HistoryConfig
}

// NewHistoryHandler builds a GET history handler with explicit page and time bounds.
// NewHistoryHandler 按明确的分页和时限构造 GET 历史处理器。
func NewHistoryHandler(auth Authenticator, history Historian, config HistoryConfig) (http.Handler, error) {
	if auth == nil || history == nil || config.Timeout <= 0 || config.DefaultPageSize == 0 ||
		config.DefaultPageSize > config.MaxPageSize || config.MaxPageSize > maxHistoryPageSize ||
		(config.OnlyRoute != (channel.WorldChannelKey{}) && !config.OnlyRoute.Valid()) ||
		(config.LocalTimeWindow && !config.OnlyRoute.Valid()) {
		return nil, ErrUnavailable
	}
	return &historyHandler{auth: auth, history: history, config: config}, nil
}

func (h *historyHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
		return
	}
	token, ok := bearer(r.Header.Values("Authorization"))
	if !ok {
		writeFailure(w, ErrUnauthenticated)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), h.config.Timeout)
	defer cancel()
	if ctx.Err() != nil {
		writeFailure(w, ErrUnavailable)
		return
	}
	actor, err := h.auth.Authenticate(ctx, token)
	switch {
	case ctx.Err() != nil:
		writeFailure(w, ErrUnavailable)
		return
	case errors.Is(err, ErrUnauthenticated):
		writeFailure(w, ErrUnauthenticated)
		return
	case err != nil:
		writeFailure(w, ErrUnavailable)
		return
	case actor.Tenant.String() == "" || strings.TrimSpace(actor.Subject) == "":
		writeFailure(w, ErrUnauthenticated)
		return
	}
	// Reuse the exact send route parser without letting a query modify route identity.
	// 复用发送接口的确切路由解析，不允许查询参数改变路由标识。
	routeRequest, routeURL := *r, *r.URL
	routeURL.RawQuery, routeURL.ForceQuery = "", false
	routeRequest.URL = &routeURL
	key, err := parseRoute(&routeRequest)
	if err != nil {
		writeFailure(w, err)
		return
	}
	if key.Tenant() != actor.Tenant || (h.config.OnlyRoute != (channel.WorldChannelKey{}) && key != h.config.OnlyRoute) {
		writeFailure(w, ErrNotFound)
		return
	}
	if h.config.OnlyRoute != (channel.WorldChannelKey{}) &&
		(r.ContentLength != 0 || len(r.TransferEncoding) != 0 || len(r.Header.Values("Idempotency-Key")) != 0) {
		writeFailure(w, ErrInvalidRequest)
		return
	}
	query, err := parseHistoryQuery(r.URL.RawQuery, h.config)
	if err != nil {
		writeFailure(w, err)
		return
	}
	if ctx.Err() != nil {
		writeFailure(w, ErrUnavailable)
		return
	}
	query.Actor, query.Channel = actor, key
	result, err := h.history.ListMessages(ctx, query)
	// Do not expose a result delivered after its authorization budget expired.
	// 授权时限到期后返回的结果不得对外公开。
	if ctx.Err() != nil {
		writeFailure(w, ErrUnavailable)
		return
	}
	if err != nil {
		writeFailure(w, err)
		return
	}
	page, ok := historyResponse(result, query.PageSize, query.PageToken)
	if !ok {
		writeFailure(w, nil)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func parseHistoryQuery(raw string, config HistoryConfig) (HistoryQuery, error) {
	if len(raw) > maxHistoryQuerySize {
		return HistoryQuery{}, ErrInvalidRequest
	}
	values, err := url.ParseQuery(raw)
	if err != nil {
		return HistoryQuery{}, ErrInvalidRequest
	}
	out := HistoryQuery{PageSize: config.DefaultPageSize}
	for key, elements := range values {
		if len(elements) != 1 {
			return HistoryQuery{}, ErrInvalidRequest
		}
		value := elements[0]
		switch key {
		case "pageSize":
			n, err := strconv.ParseUint(value, 10, 32)
			if err != nil || n > uint64(config.MaxPageSize) {
				return HistoryQuery{}, ErrInvalidRequest
			}
			if n != 0 {
				out.PageSize = uint32(n)
			}
		case "pageToken":
			if !validCursor(value) {
				return HistoryQuery{}, ErrInvalidRequest
			}
			out.PageToken = value
		case "from", "through":
			if !config.LocalTimeWindow {
				return HistoryQuery{}, ErrInvalidRequest
			}
			at, err := time.Parse(time.RFC3339Nano, value)
			if err != nil || at.IsZero() || at.Year() < 1 || at.UTC().Format(time.RFC3339Nano) != value {
				return HistoryQuery{}, ErrInvalidRequest
			}
			if key == "from" {
				out.From = at
			} else {
				out.Through = at
			}
		default:
			return HistoryQuery{}, ErrInvalidRequest
		}
	}
	return out, nil
}

func validCursor(value string) bool {
	if len(value) > maxCursorBytes {
		return false
	}
	// Check transport syntax only; the history service verifies the opaque binding.
	// 仅校验传输语法；不透明游标的绑定必须由历史服务核验。
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9', strings.ContainsRune("-._~", rune(c)):
		default:
			return false
		}
	}
	return true
}

type historyMessage struct {
	MessageID  string    `json:"messageId"`
	Body       string    `json:"body"`
	AcceptedAt time.Time `json:"acceptedAt"`
}

type listResponse struct {
	Messages      []historyMessage `json:"messages"`
	NextPageToken string           `json:"nextPageToken,omitempty"`
}

func historyResponse(page HistoryPage, size uint32, cursor string) (listResponse, bool) {
	if len(page.Messages) > int(size) || !validCursor(page.NextPageToken) ||
		(page.NextPageToken != "" && page.NextPageToken == cursor) {
		return listResponse{}, false
	}
	out := listResponse{Messages: make([]historyMessage, 0, len(page.Messages)), NextPageToken: page.NextPageToken}
	for _, envelope := range page.Messages {
		at, id, body := envelope.AcceptedAt(), envelope.ID().String(), envelope.Body()
		if id == "" || at.IsZero() || at.Year() < 0 || at.Year() > 9999 ||
			len(body) > MaxSendRequestBytes || !utf8.ValidString(body) {
			return listResponse{}, false
		}
		out.Messages = append(out.Messages, historyMessage{MessageID: id, Body: body, AcceptedAt: at})
	}
	return out, true
}

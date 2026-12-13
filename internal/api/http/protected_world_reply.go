package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// ProtectedWorldReplyContextPath resolves the original from a visible reply in one owned World.
// ProtectedWorldReplyContextPath 在单一自有世界中从可见回复解析原消息。
const ProtectedWorldReplyContextPath = "/v1/chat/world/replies/context"

// NewProtectedWorldReplyContextHandler bounds concurrent lookups independently of messaging.
// NewProtectedWorldReplyContextHandler 独立于消息发送限制并发查询。
func NewProtectedWorldReplyContextHandler(timeout time.Duration,
	resolve func(context.Context, string, message.ID) (message.Envelope, error), diagnostic SendDiagnostics,
) (http.Handler, error) {
	if timeout <= 0 || timeout > 3*time.Second || resolve == nil {
		return nil, ErrUnavailable
	}
	slots := make(chan struct{}, 4)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		reject := func(err error) {
			code := writeFailure(w, err)
			if diagnostic != nil {
				reason := logging.NoReason
				if code == http.StatusNotFound || code == http.StatusUnauthorized {
					reason = logging.NotAllowed
				}
				diagnostic.TryLog(logging.Event{Module: logging.Channel, Code: logging.RequestRejected, Reason: reason})
			}
		}
		if r.URL.Path != ProtectedWorldReplyContextPath || r.URL.EscapedPath() != ProtectedWorldReplyContextPath {
			reject(ErrNotFound)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		raw, ok := bearer(r.Header.Values("Authorization"))
		if !ok || len(raw) > protectedExchangeTokenBytes {
			reject(ErrUnauthenticated)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 0 {
			reject(ErrInvalidRequest)
			return
		}
		var request struct {
			ReplyID string `json:"replyId"`
		}
		if readJSONBody(w, r, 256, &request) != nil {
			reject(ErrInvalidRequest)
			return
		}
		id, err := message.ParseID(request.ReplyID)
		if err != nil {
			reject(ErrInvalidRequest)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.Header().Set("Retry-After", "1")
			reject(ErrRateLimited)
			return
		}
		ctx, stop := context.WithTimeout(r.Context(), timeout)
		defer stop()
		item, err := resolve(ctx, raw, id)
		if !locationDeadline(ctx) {
			reject(ErrUnavailable)
			return
		}
		if err != nil {
			reject(err)
			return
		}
		if item.ID() == (message.ID{}) || item.ID() == id || item.AcceptedAt().IsZero() || item.IsReply() {
			reject(ErrUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, struct {
			MessageID  string    `json:"messageId"`
			Body       string    `json:"body"`
			AcceptedAt time.Time `json:"acceptedAt"`
		}{item.ID().String(), item.Body(), item.AcceptedAt()})
		if diagnostic != nil {
			diagnostic.TryLog(logging.Event{Module: logging.Channel, Code: logging.WorkCompleted})
		}
	}), nil
}

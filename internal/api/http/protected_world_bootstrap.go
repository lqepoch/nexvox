package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ProtectedWorldBootstrapPath is reserved for an explicitly mounted owned recovery profile.
// ProtectedWorldBootstrapPath 仅供显式挂载的自有恢复配置使用。
const ProtectedWorldBootstrapPath = "/v1/chat/world/recovery/bootstrap"

// ProtectedWorldBootstrap is a private response from an exact authorized World snapshot.
// ProtectedWorldBootstrap 是确切且已授权世界频道快照的私有响应。
type ProtectedWorldBootstrap struct {
	Channel  string
	Epoch    string
	Offset   uint64
	Ticket   string
	Messages []message.Envelope
}

// NewProtectedWorldBootstrapHandler creates a single private POST endpoint without mounting it.
// NewProtectedWorldBootstrapHandler 创建单一私有 POST 处理器，不主动挂载。
func NewProtectedWorldBootstrapHandler(timeout time.Duration, issue func(context.Context, string) (ProtectedWorldBootstrap, error)) (http.Handler, error) {
	if timeout <= 0 || timeout > 5*time.Second || issue == nil {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		if r.URL.Path != ProtectedWorldBootstrapPath || r.URL.EscapedPath() != ProtectedWorldBootstrapPath {
			writeFailure(w, ErrNotFound)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		token, ok := bearer(r.Header.Values("Authorization"))
		if !ok || len(token) > protectedExchangeTokenBytes {
			writeFailure(w, ErrUnauthenticated)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery || r.ContentLength != 0 || len(r.TransferEncoding) != 0 ||
			len(r.Header.Values("Idempotency-Key")) != 0 {
			writeFailure(w, ErrInvalidRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if !locationDeadline(ctx) {
			writeFailure(w, ErrUnavailable)
			return
		}
		out, err := issue(ctx, token)
		if !locationDeadline(ctx) {
			writeFailure(w, ErrUnavailable)
			return
		}
		if err != nil {
			writeFailure(w, err)
			return
		}
		if out.Channel == "" || out.Epoch == "" || out.Ticket == "" || len(out.Messages) > 24 {
			writeFailure(w, ErrUnavailable)
			return
		}
		type row struct {
			MessageID  string    `json:"messageId"`
			Body       string    `json:"body"`
			AcceptedAt time.Time `json:"acceptedAt"`
			Reply      bool      `json:"reply,omitempty"`
		}
		messages := make([]row, 0, len(out.Messages))
		for _, item := range out.Messages {
			if item.ID().String() == "" || item.AcceptedAt().IsZero() {
				writeFailure(w, ErrUnavailable)
				return
			}
			messages = append(messages, row{item.ID().String(), item.Body(), item.AcceptedAt(), item.IsReply()})
		}
		writeJSON(w, http.StatusOK, struct {
			Channel  string `json:"channel"`
			Epoch    string `json:"epoch"`
			Offset   uint64 `json:"offset"`
			Ticket   string `json:"subscriptionToken"`
			Messages []row  `json:"messages"`
		}{out.Channel, out.Epoch, out.Offset, out.Ticket, messages})
	}), nil
}

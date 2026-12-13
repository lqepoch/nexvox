package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const (
	PrivateExchangePath = "/v1/chat/private/session/exchange"
	PrivateSendPath     = "/v1/chat/private/send"
	PrivateInboxPath    = "/v1/chat/private/conversations"
	PrivateHistoryPath  = "/v1/chat/private/history"
	PrivateReadPath     = "/v1/chat/private/read"
)

// PrivateInboxOperations exposes only viewer-scoped results from the existing private authority.
// PrivateInboxOperations 只提供现有私信权限体系下当前查看者可见的结果。
type PrivateInboxOperations struct {
	Send        func(context.Context, identity.SessionReference, privatepolicy.PeerReference, message.ID, string) (message.ID, error)
	List        func(context.Context, identity.SessionReference, int, string) (PrivateInboxResponse, error)
	History     func(context.Context, identity.SessionReference, message.ID, int) ([]PrivateInboxMessage, error)
	Acknowledge func(context.Context, identity.SessionReference, message.ID, message.ID, uint64) error
}

type PrivateInboxMessage struct {
	ID      string `json:"messageId"`
	Body    string `json:"body"`
	Ordinal string `json:"ordinal"`
}

type PrivateInboxConversation struct {
	ID       string    `json:"conversationId"`
	Activity time.Time `json:"activity"`
	Preview  string    `json:"preview"`
	Unread   bool      `json:"unread"`
}

type PrivateInboxResponse struct {
	Conversations []PrivateInboxConversation `json:"conversations"`
	Next          string                     `json:"next,omitempty"`
	IndexedSince  time.Time                  `json:"indexedSince"`
}

// NewPrivateInboxHandler binds the anchored private credential, never the World credential.
// NewPrivateInboxHandler 仅绑定私信锚点凭证，不接受世界频道凭证。
func NewPrivateInboxHandler(sessions *identity.ProtectedSessions, ops PrivateInboxOperations, timeout time.Duration, diagnostics SendDiagnostics) (http.Handler, error) {
	if sessions == nil || ops.Send == nil || ops.List == nil || ops.History == nil || ops.Acknowledge == nil || timeout <= 0 || timeout > 3*time.Second {
		return nil, ErrUnavailable
	}
	send, err := newProtectedPrivateHandler(sessions, PrivateTestOperations{
		Send: func(ctx context.Context, ref identity.SessionReference, request PrivateTestRequest, retry message.ID, body string) (message.ID, error) {
			return ops.Send(ctx, ref, request.Peer, retry, body)
		},
	}, timeout, diagnostics, PrivateSendPath, "", "")
	if err != nil {
		return nil, err
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) {
			code := writeFailure(w, err)
			if diagnostics != nil {
				reason := logging.NoReason
				if code == http.StatusUnauthorized || code == http.StatusNotFound {
					reason = logging.NotAllowed
				}
				diagnostics.TryLog(logging.Event{Module: logging.Message, Code: logging.RequestRejected, Reason: reason})
			}
		}

		path := r.URL.Path
		if path != r.URL.EscapedPath() || (path != PrivateSendPath && path != PrivateInboxPath && path != PrivateHistoryPath && path != PrivateReadPath) {
			fail(ErrNotFound)
			return
		}
		if path == PrivateSendPath {
			send.ServeHTTP(w, r)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		token, ok := bearer(r.Header.Values("Authorization"))
		if !ok || len(token) > protectedExchangeTokenBytes {
			fail(ErrUnauthenticated)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 0 {
			fail(ErrInvalidRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		ref, err := sessions.Bind(ctx, token)
		initial, valid := ref.Initial()
		if err != nil || !valid {
			fail(ErrUnauthenticated)
			return
		}
		ctx, deadline := context.WithDeadline(ctx, initial.ExpiresAt)
		defer deadline()
		var response any
		switch path {
		case PrivateInboxPath:
			var input struct {
				Limit int    `json:"limit"`
				After string `json:"after"`
			}
			if readJSONBody(w, r, 1024, &input) != nil || input.Limit < 1 || input.Limit > 6 || len(input.After) > 384 {
				err = privatemessage.ErrInvalid
				break
			}
			response, err = ops.List(ctx, ref, input.Limit, input.After)
		case PrivateHistoryPath:
			var input struct {
				ID    string `json:"conversationId"`
				Limit int    `json:"limit"`
			}
			if readJSONBody(w, r, 512, &input) != nil || input.Limit < 1 || input.Limit > privatemessage.MaxRecent {
				err = privatemessage.ErrInvalid
				break
			}
			id, parseErr := message.ParseID(input.ID)
			if parseErr != nil {
				err = privatemessage.ErrInvalid
				break
			}
			rows, callErr := ops.History(ctx, ref, id, input.Limit)
			err = callErr
			response = struct {
				Messages []PrivateInboxMessage `json:"messages"`
			}{rows}
		case PrivateReadPath:
			var input struct {
				ID      string `json:"conversationId"`
				Message string `json:"messageId"`
				Ordinal string `json:"ordinal"`
			}
			if readJSONBody(w, r, 512, &input) != nil {
				err = privatemessage.ErrInvalid
				break
			}
			conversation, ce := message.ParseID(input.ID)
			id, ie := message.ParseID(input.Message)
			n, ne := strconv.ParseUint(input.Ordinal, 10, 64)
			if ce != nil || ie != nil || ne != nil || n == 0 || strconv.FormatUint(n, 10) != input.Ordinal {
				err = privatemessage.ErrInvalid
				break
			}
			err = ops.Acknowledge(ctx, ref, conversation, id, n)
			response = struct {
				Marked bool `json:"marked"`
			}{true}
		}
		switch {
		case !locationDeadline(ctx):
			fail(ErrUnavailable)
		case errors.Is(err, identity.ErrUnauthenticated):
			fail(ErrUnauthenticated)
		case errors.Is(err, privatemessage.ErrDenied):
			fail(ErrNotFound)
		case errors.Is(err, privatemessage.ErrInvalid):
			fail(ErrInvalidRequest)
		case err != nil:
			fail(ErrUnavailable)
		default:
			writeJSON(w, http.StatusOK, response)
			if diagnostics != nil {
				diagnostics.TryLog(logging.Event{Module: logging.Message, Code: logging.WorkCompleted})
			}
		}
	}), nil
}

// NewPrivateExchangeHandler exposes the isolated private session exchange on the product API.
// NewPrivateExchangeHandler 在产品 API 上提供隔离的私信会话交换。
func NewPrivateExchangeHandler(issuer *identity.ProtectedSessions, timeout time.Duration, diagnostics SendDiagnostics) (http.Handler, error) {
	if !issuer.HasPrivateAnchor() {
		return nil, ErrUnavailable
	}
	return protectedExchangeHandler(PrivateExchangePath, issuer, timeout, diagnostics)
}

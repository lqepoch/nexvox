package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const (
	// PrivateTestSendPath is the explicitly owned, non-public private test send path.
	// PrivateTestSendPath 是显式托管、非公开的私信测试发送路径。
	PrivateTestSendPath = "/internal/test/private/send"
	// PrivateTestRecentPath is the explicitly owned private test history path.
	// PrivateTestRecentPath 是显式托管的私信测试历史路径。
	PrivateTestRecentPath = "/internal/test/private/recent"
	// PrivateTestAcknowledgePath advances only the current viewer's owned self marker.
	// PrivateTestAcknowledgePath 只推进当前查看者的自有阅读位置。
	PrivateTestAcknowledgePath = "/internal/test/private/acknowledge"
	// PrivateTestExchangePath issues a distinct anchored session for the owned test profile.
	// PrivateTestExchangePath 为自有测试配置签发独立的带锚点会话。
	PrivateTestExchangePath = "/internal/test/private/exchange"
)

// PrivateTestRequest contains an opaque peer reference only. The use case must bind it to an independently owned fixed target.
// PrivateTestRequest 仅包含不透明的对端引用；用例必须将其绑定至独立拥有的固定目标。
type PrivateTestRequest struct {
	Peer privatepolicy.PeerReference
}

// PrivateTestMessage carries a verified history item without authority keys.
// PrivateTestMessage 携带已验证的历史记录，不含权威键。
type PrivateTestMessage struct {
	ID            message.ID
	Body          string
	ReadReference string
}

// PrivateTestOperations are independent send and history use cases for the owned test host.
// PrivateTestOperations 是该自有测试主机独立的发送和历史用例。
type PrivateTestOperations struct {
	Send        func(context.Context, identity.SessionReference, PrivateTestRequest, message.ID, string) (message.ID, error)
	Read        func(context.Context, identity.SessionReference, PrivateTestRequest, int) ([]PrivateTestMessage, error)
	Acknowledge func(context.Context, identity.SessionReference, PrivateTestRequest, string) error
}

// NewProtectedPrivateTestHandler does not mount routes or choose a storage authority.
// NewProtectedPrivateTestHandler 不挂载路由，也不选择存储权威。
func NewProtectedPrivateTestHandler(sessions *identity.ProtectedSessions, ops PrivateTestOperations, timeout time.Duration, diagnostic SendDiagnostics) (http.Handler, error) {
	return newProtectedPrivateHandler(sessions, ops, timeout, diagnostic, PrivateTestSendPath, PrivateTestRecentPath, PrivateTestAcknowledgePath)
}

func newProtectedPrivateHandler(sessions *identity.ProtectedSessions, ops PrivateTestOperations, timeout time.Duration, diagnostic SendDiagnostics, sendPath, readPath, markerPath string) (http.Handler, error) {
	if sessions == nil || ops.Send == nil || (readPath != "" && ops.Read == nil) || timeout <= 0 || timeout > 3*time.Second {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) {
			code := writeFailure(w, err)
			if diagnostic == nil {
				return
			}
			reason := logging.NoReason
			if code == http.StatusNotFound || code == http.StatusUnauthorized {
				reason = logging.NotAllowed
			}
			diagnostic.TryLog(logging.Event{Module: logging.Message, Code: logging.RequestRejected, Reason: reason})
		}
		path := r.URL.Path
		marker := markerPath != "" && path == markerPath && ops.Acknowledge != nil
		if (path != sendPath && (readPath == "" || path != readPath) && !marker) || r.URL.EscapedPath() != path {
			fail(ErrNotFound)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		credential, ok := bearer(r.Header.Values("Authorization"))
		if !ok || len(credential) > protectedExchangeTokenBytes {
			fail(ErrUnauthenticated)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 0 {
			fail(ErrInvalidRequest)
			return
		}
		op, stop := context.WithTimeout(r.Context(), timeout)
		defer stop()
		ref, err := sessions.Bind(op, credential)
		initial, ok := ref.Initial()
		if err != nil || !ok {
			fail(ErrUnauthenticated)
			return
		}
		op, deadline := context.WithDeadline(op, initial.ExpiresAt)
		defer deadline()
		finish := func(value any) {
			if !locationDeadline(op) {
				fail(ErrUnavailable)
				return
			}
			writeJSON(w, http.StatusOK, value)
			if diagnostic != nil {
				diagnostic.TryLog(logging.Event{Module: logging.Message, Code: logging.WorkCompleted})
			}
		}
		if path == sendPath {
			var in struct {
				Peer  string `json:"peer"`
				Retry string `json:"retryKey"`
				Body  string `json:"body"`
			}
			if readJSONBody(w, r, 28*1024, &in) != nil || in.Body == "" || len(in.Body) > privatemessage.MaxBodyBytes || !utf8.ValidString(in.Body) {
				fail(ErrInvalidRequest)
				return
			}
			peer, pe := privatepolicy.ParsePeerReference(in.Peer)
			retry, re := message.ParseID(in.Retry)
			if pe != nil || re != nil {
				fail(ErrInvalidRequest)
				return
			}
			if !locationDeadline(op) {
				fail(ErrUnavailable)
				return
			}
			id, err := ops.Send(op, ref, PrivateTestRequest{Peer: peer}, retry, in.Body)
			switch {
			case !locationDeadline(op):
				fail(ErrUnavailable)
			case errors.Is(err, privatemessage.ErrDenied):
				fail(ErrNotFound)
			case errors.Is(err, privatemessage.ErrConflict):
				fail(ErrConflict)
			case err != nil || id.String() == "":
				fail(ErrUnavailable)
			default:
				finish(struct {
					ID string `json:"messageId"`
				}{ID: id.String()})
			}
			return
		}
		if marker {
			var in struct {
				Peer          string `json:"peer"`
				ReadReference string `json:"readReference"`
			}
			if readJSONBody(w, r, 512, &in) != nil || in.ReadReference == "" || len(in.ReadReference) > 128 {
				fail(ErrInvalidRequest)
				return
			}
			peer, err := privatepolicy.ParsePeerReference(in.Peer)
			if err != nil {
				fail(ErrInvalidRequest)
				return
			}
			err = ops.Acknowledge(op, ref, PrivateTestRequest{Peer: peer}, in.ReadReference)
			switch {
			case !locationDeadline(op):
				fail(ErrUnavailable)
			case errors.Is(err, privatemessage.ErrDenied):
				fail(ErrNotFound)
			case err != nil:
				fail(ErrUnavailable)
			default:
				finish(struct {
					Marked bool `json:"marked"`
				}{Marked: true})
			}
			return
		}
		var in struct {
			Peer  string `json:"peer"`
			Limit int    `json:"limit"`
		}
		if readJSONBody(w, r, 512, &in) != nil || in.Limit < 1 || in.Limit > privatemessage.MaxRecent {
			fail(ErrInvalidRequest)
			return
		}
		peer, err := privatepolicy.ParsePeerReference(in.Peer)
		if err != nil {
			fail(ErrInvalidRequest)
			return
		}
		if !locationDeadline(op) {
			fail(ErrUnavailable)
			return
		}
		results, err := ops.Read(op, ref, PrivateTestRequest{Peer: peer}, in.Limit)
		if !locationDeadline(op) {
			fail(ErrUnavailable)
			return
		}
		if errors.Is(err, privatemessage.ErrDenied) {
			fail(ErrNotFound)
			return
		}
		if err != nil || len(results) == 0 || len(results) > in.Limit {
			fail(ErrUnavailable)
			return
		}
		type item struct {
			ID            string `json:"messageId"`
			Body          string `json:"body"`
			ReadReference string `json:"readReference,omitempty"`
		}
		out := make([]item, 0, len(results))
		for i, result := range results {
			if result.ID.String() == "" || result.Body == "" || len(result.Body) > privatemessage.MaxBodyBytes || !utf8.ValidString(result.Body) {
				fail(ErrUnavailable)
				return
			}
			if len(result.ReadReference) > 128 || result.ReadReference != "" && (ops.Acknowledge == nil || i != 0) ||
				ops.Acknowledge != nil && i == 0 && result.ReadReference == "" {
				fail(ErrUnavailable)
				return
			}
			out = append(out, item{ID: result.ID.String(), Body: result.Body, ReadReference: result.ReadReference})
		}
		finish(struct {
			Messages []item `json:"messages"`
		}{Messages: out})
	}), nil
}

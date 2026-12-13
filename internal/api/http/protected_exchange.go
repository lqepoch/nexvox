package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// ProtectedExchangePath is reserved for explicit mounting by an approved protected host.
// ProtectedExchangePath 仅供经过批准的受保护主机显式挂载。
const ProtectedExchangePath = "/v1/chat/sessions/exchange"

const (
	protectedExchangeBodyBytes  = 512
	protectedExchangeTokenBytes = 8 * 1024
)

// ProtectedSessionIssuer supplies confirmed issuance, not just authentication or eligibility.
// ProtectedSessionIssuer 提供已确认的会话签发，而不只是认证或资格。
type ProtectedSessionIssuer interface {
	Exchange(context.Context, string, message.ID) (identity.SessionBearer, time.Time, error)
}

// NewProtectedExchangeHandler does not mount a route or choose an identity provider.
// NewProtectedExchangeHandler 不挂载路由，也不选择身份提供方。
func NewProtectedExchangeHandler(issuer ProtectedSessionIssuer, timeout time.Duration, diagnostics SendDiagnostics) (http.Handler, error) {
	return protectedExchangeHandler(ProtectedExchangePath, issuer, timeout, diagnostics)
}

// NewProtectedPrivateTestExchangeHandler adapts the same exchange contract under the owned test path.
// NewProtectedPrivateTestExchangeHandler 在自有测试路径复用同一会话交换契约。
func NewProtectedPrivateTestExchangeHandler(issuer *identity.ProtectedSessions, timeout time.Duration, diagnostics SendDiagnostics) (http.Handler, error) {
	if !issuer.HasPrivateAnchor() {
		return nil, ErrUnavailable
	}
	return protectedExchangeHandler(PrivateTestExchangePath, issuer, timeout, diagnostics)
}

func protectedExchangeHandler(path string, issuer ProtectedSessionIssuer, timeout time.Duration, diagnostics SendDiagnostics) (http.Handler, error) {
	if issuer == nil || timeout <= 0 || timeout > 5*time.Second {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		record := func(code logging.Code, reason logging.Reason) {
			if diagnostics != nil {
				diagnostics.TryLog(logging.Event{Module: logging.Identity, Code: code, Reason: reason})
			}
		}
		fail := func(err error) {
			code := writeFailure(w, err)
			reason := logging.NoReason
			switch code {
			case http.StatusBadRequest:
				reason = logging.InvalidInput
			case http.StatusUnauthorized, http.StatusNotFound:
				reason = logging.NotAllowed
			}
			record(logging.RequestRejected, reason)
		}
		if r.URL.Path != path || r.URL.EscapedPath() != path {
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
		op, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if !locationDeadline(op) {
			fail(ErrUnavailable)
			return
		}
		var input struct {
			Character string `json:"characterId"`
		}
		if err := readJSONBody(w, r, protectedExchangeBodyBytes, &input); err != nil {
			fail(ErrInvalidRequest)
			return
		}
		character, err := message.ParseID(input.Character)
		if err != nil {
			fail(ErrInvalidRequest)
			return
		}
		if !locationDeadline(op) {
			fail(ErrUnavailable)
			return
		}
		session, expiry, err := issuer.Exchange(op, credential, character)
		now := time.Now()
		_, expiryFormat := expiry.UTC().MarshalText()
		if !locationDeadline(op) {
			fail(ErrUnavailable)
			return
		}
		switch {
		case errors.Is(err, identity.ErrUnauthenticated):
			fail(ErrUnauthenticated)
			return
		case err != nil || expiryFormat != nil || !expiry.After(now) || session.Reveal() == "":
			fail(ErrUnavailable)
			return
		}
		writeJSON(w, http.StatusCreated, struct {
			Token  string    `json:"sessionToken"`
			Expiry time.Time `json:"expiresAt"`
		}{session.Reveal(), expiry.UTC()})
		record(logging.WorkCompleted, logging.NoReason)
	}), nil
}

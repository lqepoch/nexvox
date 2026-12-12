package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/observability/logging"
)

type captureSendDiagnostics []logging.Event

func (c *captureSendDiagnostics) TryLog(event logging.Event) { *c = append(*c, event) }

func TestSendDiagnosticsMatchesFinalResponseOnly(t *testing.T) {
	verified := actor(t)
	accepted := receipt(t, false)
	const privateBody = `{"body":"synthetic private body"}`
	privateErr := errors.New("synthetic private dependency detail")
	for _, tc := range []struct {
		name       string
		status     int
		reason     logging.Reason
		authErr    error
		sendErr    error
		alter      func(*http.Request)
		lateResult bool
	}{
		{name: "accepted", status: http.StatusAccepted},
		{name: "bad method", status: http.StatusMethodNotAllowed, reason: logging.InvalidInput, alter: func(r *http.Request) { r.Method = http.MethodGet }},
		{name: "missing bearer", status: http.StatusUnauthorized, reason: logging.NotAllowed, alter: func(r *http.Request) { r.Header.Del("Authorization") }},
		{name: "unauthenticated", status: http.StatusUnauthorized, reason: logging.NotAllowed, authErr: fmt.Errorf("%w: %v", ErrUnauthenticated, privateErr)},
		{name: "different tenant", status: http.StatusNotFound, reason: logging.NotAllowed, alter: func(r *http.Request) {
			r.URL.Path = strings.Replace(r.URL.Path, "tenant-a", "tenant-b", 1)
		}},
		{name: "invalid key", status: http.StatusBadRequest, reason: logging.InvalidInput, alter: func(r *http.Request) { r.Header.Del("Idempotency-Key") }},
		{name: "visible denial", status: http.StatusForbidden, reason: logging.NotAllowed, sendErr: ErrDenied},
		{name: "concealed denial", status: http.StatusNotFound, reason: logging.NotAllowed, sendErr: ErrNotFound},
		{name: "conflict", status: http.StatusConflict, reason: logging.Conflict, sendErr: ErrConflict},
		{name: "budget", status: http.StatusTooManyRequests, reason: logging.BudgetExceeded, sendErr: ErrRateLimited},
		{name: "unknown error", status: http.StatusInternalServerError, sendErr: privateErr},
		{name: "late acceptance suppressed", status: http.StatusServiceUnavailable, lateResult: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invoke := func(rec SendDiagnostics) *httptest.ResponseRecorder {
				t.Helper()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				req := makeRequest(http.MethodPost, fixturePath, privateBody).WithContext(ctx)
				if tc.alter != nil {
					tc.alter(req)
				}
				handler, err := NewSendHandlerWithDiagnostics(
					authFunc(func(context.Context, string) (Actor, error) { return verified, tc.authErr }),
					sendFunc(func(context.Context, SendCommand) (SendReceipt, error) {
						if tc.lateResult {
							cancel()
						}
						return accepted, tc.sendErr
					}), time.Second, rec)
				if err != nil {
					t.Fatal(err)
				}
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, req)
				return w
			}
			var events captureSendDiagnostics
			with, without := invoke(&events), invoke(nil)
			if with.Code != tc.status || with.Code != without.Code || with.Body.String() != without.Body.String() ||
				!reflect.DeepEqual(with.Result().Header, without.Result().Header) {
				t.Fatalf("unexpected wire decision with/without diagnostics: %d/%d, want %d", with.Code, without.Code, tc.status)
			}
			want := logging.Event{Module: logging.API, Code: logging.RequestRejected, Reason: tc.reason}
			if tc.status == http.StatusAccepted {
				want.Code = logging.WorkCompleted
			}
			if len(events) != 1 || events[0] != want {
				t.Fatalf("diagnostic outcomes = %v, want only %v", events, want)
			}
		})
	}
}

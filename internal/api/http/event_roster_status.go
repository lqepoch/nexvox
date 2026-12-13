package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/rosterstatus"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// TimedEventRosterStatusSuffix identifies the bounded player roster status operation.
// TimedEventRosterStatusSuffix 标识有界玩家名册状态查询操作。
const TimedEventRosterStatusSuffix = "/member-statuses"

// NewEventRosterStatusHandler accepts only scoped roster selectors, not connection identifiers or game status claims.
// NewEventRosterStatusHandler 仅接受限域名册选择符，不接收连接标识或游戏状态声明。
func NewEventRosterStatusHandler(scope channel.ChannelScope, timeout time.Duration,
	observe func(context.Context, string, channel.RoutingKey, []identity.UserID) ([]rosterstatus.Member, error), diagnostic SendDiagnostics,
) (http.Handler, error) {
	if !scope.Valid() || timeout <= 0 || timeout > 3*time.Second || observe == nil {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		reject := func(err error) {
			code := writeFailure(w, err)
			if diagnostic != nil {
				reason := logging.NoReason
				if code == http.StatusUnauthorized || code == http.StatusNotFound {
					reason = logging.NotAllowed
				}
				diagnostic.TryLog(logging.Event{Module: logging.Channel, Code: logging.RequestRejected, Reason: reason})
			}
		}
		leaf, prefix := strings.CutPrefix(r.URL.Path, TimedEventPlayerPath+"/")
		raw, suffix := strings.CutSuffix(leaf, TimedEventRosterStatusSuffix)
		id, err := channel.ParseChannelID(raw)
		if !prefix || !suffix || err != nil || r.URL.EscapedPath() != r.URL.Path {
			reject(ErrNotFound)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		token, ok := bearer(r.Header.Values("Authorization"))
		if !ok || len(token) > protectedExchangeTokenBytes {
			reject(ErrUnauthenticated)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 0 {
			reject(ErrInvalidRequest)
			return
		}
		var input struct {
			Accounts []string `json:"accounts"`
		}
		if readJSONBody(w, r, 2048, &input) != nil || len(input.Accounts) == 0 || len(input.Accounts) > identity.MaxRosterStatusSubjects {
			reject(ErrInvalidRequest)
			return
		}
		targets := make([]identity.UserID, 0, len(input.Accounts))
		asked := make(map[identity.UserID]bool, len(input.Accounts))
		for _, input := range input.Accounts {
			who, err := identity.ParseUserID(input)
			if err != nil || asked[who] {
				reject(ErrInvalidRequest)
				return
			}
			asked[who] = true
			targets = append(targets, who)
		}
		route, valid := channel.NewRoutingKey(channel.KindEvent, scope, id)
		if !valid {
			reject(ErrNotFound)
			return
		}
		call, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		rows, err := observe(call, token, route, targets)
		if errors.Is(err, identity.ErrUnauthenticated) {
			reject(ErrNotFound)
			return
		}
		if err != nil || !locationDeadline(call) || len(rows) > len(targets) {
			reject(ErrUnavailable)
			return
		}
		type memberStatus struct {
			Account    string             `json:"account"`
			Connection rosterstatus.State `json:"connection"`
			Activity   rosterstatus.State `json:"activity"`
		}
		result := make([]memberStatus, 0, len(rows))
		for _, row := range rows {
			if !asked[row.Account] ||
				(row.Connection != rosterstatus.Connected && row.Connection != rosterstatus.NotObserved && row.Connection != rosterstatus.Unknown) ||
				(row.Activity != rosterstatus.Recent && row.Activity != rosterstatus.NotObserved && row.Activity != rosterstatus.Unknown) {
				reject(ErrUnavailable)
				return
			}
			delete(asked, row.Account)
			result = append(result, memberStatus{row.Account.String(), row.Connection, row.Activity})
		}
		writeJSON(w, http.StatusOK, struct {
			Members []memberStatus `json:"members"`
		}{Members: result})
		if diagnostic != nil {
			diagnostic.TryLog(logging.Event{Module: logging.Channel, Code: logging.WorkCompleted})
		}
	}), nil
}

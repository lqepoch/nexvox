package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// TimedEventControlPath is the separate workload-only channel management surface.
// TimedEventControlPath 是独立的、仅供工作负载使用的频道管理路径。
const TimedEventControlPath = "/v1/control/chat/events"

// TimedEventControlInput describes one uniquely addressable event occurrence.
// TimedEventControlInput 描述一个可唯一定位的活动实例。
type TimedEventControlInput struct {
	Retry     message.ID
	Label     string
	OpensAt   time.Time
	ExpiresAt time.Time
}

// TimedEventRosterInput conveys an exact game decision without trusting player identity fields.
// TimedEventRosterInput 传递确切游戏授权，不信任玩家身份字段。
type TimedEventRosterInput struct {
	Account            identity.UserID
	DefinitionRevision uint64
	ExpectedMembership uint64
	GameRosterRevision uint64
	Present            bool
	Subscribe          bool
	Send               bool
}

// TimedEventControlView holds only the exact event definition suitable for management output.
// TimedEventControlView 仅包含可作为管理响应返回的确切活动定义。
type TimedEventControlView struct {
	Definition channel.ChannelDefinition
	Label      string
}

// TimedEventControlOperations deliberately do not grant players or share private-chat credentials.
// TimedEventControlOperations 不授予玩家权限，也不复用私信凭据。
type TimedEventControlOperations struct {
	Create  func(context.Context, identity.WorkloadEvidence, TimedEventControlInput) (TimedEventControlView, error)
	Get     func(context.Context, identity.WorkloadEvidence, channel.RoutingKey) (TimedEventControlView, error)
	Archive func(context.Context, identity.WorkloadEvidence, channel.RoutingKey, uint64) (TimedEventControlView, error)
	Roster  func(context.Context, identity.WorkloadEvidence, channel.RoutingKey, TimedEventRosterInput) (uint64, error)
}

// NewTimedEventControlHandler keeps the configured scope, workload identity and transport parsing separate.
// NewTimedEventControlHandler 分开处理配置范围、工作负载身份及传输参数解析。
func NewTimedEventControlHandler(scope channel.ChannelScope, auth *identity.WorkloadAuthenticator, ops TimedEventControlOperations, timeout time.Duration, diagnostics SendDiagnostics) (http.Handler, error) {
	if !scope.Valid() || auth == nil || ops.Create == nil || ops.Get == nil || ops.Archive == nil || ops.Roster == nil ||
		timeout <= 0 || timeout > 3*time.Second {
		return nil, ErrUnavailable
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
				diagnostics.TryLog(logging.Event{Module: logging.Channel, Code: logging.RequestRejected, Reason: reason})
			}
		}
		path := r.URL.Path
		create := path == TimedEventControlPath
		var route channel.RoutingKey
		var archive, roster bool
		var account identity.UserID
		if !create {
			leaf, valid := strings.CutPrefix(path, TimedEventControlPath+"/")
			if !valid {
				fail(ErrNotFound)
				return
			}
			var member string
			leaf, member, roster = strings.Cut(leaf, "/members/")
			if roster {
				var err error
				account, err = identity.ParseUserID(member)
				if err != nil {
					fail(ErrNotFound)
					return
				}
			} else {
				leaf, archive = strings.CutSuffix(leaf, "/archive")
			}
			id, err := channel.ParseChannelID(leaf)
			if err != nil {
				fail(ErrNotFound)
				return
			}
			route, valid = channel.NewRoutingKey(channel.KindEvent, scope, id)
			if !valid {
				fail(ErrNotFound)
				return
			}
		}
		if r.URL.EscapedPath() != path {
			fail(ErrNotFound)
			return
		}
		method := http.MethodGet
		if create || archive || roster {
			method = http.MethodPost
		}
		if r.Method != method {
			w.Header().Set("Allow", method)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		token, ok := bearer(r.Header.Values("Authorization"))
		if !ok || len(token) > protectedExchangeTokenBytes {
			fail(ErrUnauthenticated)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 0 || method == http.MethodGet && r.ContentLength != 0 {
			fail(ErrInvalidRequest)
			return
		}
		call, stop := context.WithTimeout(r.Context(), timeout)
		defer stop()
		proof, err := auth.Authenticate(call, token)
		if errors.Is(err, identity.ErrUnauthenticated) {
			fail(ErrUnauthenticated)
			return
		}
		if err != nil {
			fail(ErrUnavailable)
			return
		}
		_, expires, allowed := proof.EvidenceFor(scope, time.Now())
		if !allowed {
			fail(ErrUnauthenticated)
			return
		}
		call, deadline := context.WithDeadline(call, expires)
		defer deadline()
		var view TimedEventControlView
		switch {
		case create:
			var input struct {
				Retry string `json:"retryKey"`
				Label string `json:"label"`
				Opens string `json:"opensAt"`
				Ends  string `json:"expiresAt"`
			}
			if readJSONBody(w, r, 2048, &input) != nil || input.Label == "" || len(input.Label) > 128 || !utf8.ValidString(input.Label) {
				fail(ErrInvalidRequest)
				return
			}
			retry, re := message.ParseID(input.Retry)
			opens, oe := time.Parse(time.RFC3339Nano, input.Opens)
			ends, ee := time.Parse(time.RFC3339Nano, input.Ends)
			if re != nil || oe != nil || ee != nil || opens.UTC().Format(time.RFC3339Nano) != input.Opens || ends.UTC().Format(time.RFC3339Nano) != input.Ends {
				fail(ErrInvalidRequest)
				return
			}
			view, err = ops.Create(call, proof, TimedEventControlInput{Retry: retry, Label: input.Label, OpensAt: opens, ExpiresAt: ends})
		case roster:
			var input struct {
				Definition string `json:"definitionRevision"`
				Expected   string `json:"expectedMembership"`
				Roster     string `json:"rosterRevision"`
				Present    *bool  `json:"present"`
				Subscribe  *bool  `json:"subscribe"`
				Send       *bool  `json:"send"`
			}
			if readJSONBody(w, r, 512, &input) != nil || input.Present == nil || input.Subscribe == nil || input.Send == nil {
				fail(ErrInvalidRequest)
				return
			}
			definition, de := parseEventRevision(input.Definition)
			expected, ee := parseEventRevision(input.Expected)
			rosterVersion, re := parseEventRevision(input.Roster)
			if !de || !ee || !re || definition == 0 || rosterVersion == 0 {
				fail(ErrInvalidRequest)
				return
			}
			revision, err := ops.Roster(call, proof, route, TimedEventRosterInput{
				Account: account, DefinitionRevision: definition, ExpectedMembership: expected, GameRosterRevision: rosterVersion,
				Present: *input.Present, Subscribe: *input.Subscribe, Send: *input.Send,
			})
			if !locationDeadline(call) {
				fail(ErrUnavailable)
				return
			}
			if err != nil || revision == 0 {
				if err == nil {
					err = ErrUnavailable
				}
				fail(err)
				return
			}
			writeJSON(w, http.StatusOK, struct {
				Revision string `json:"membershipRevision"`
			}{strconv.FormatUint(revision, 10)})
			if diagnostics != nil {
				diagnostics.TryLog(logging.Event{Module: logging.Channel, Code: logging.WorkCompleted})
			}
			return

		case archive:
			var input struct {
				Revision string `json:"expectedRevision"`
			}
			if readJSONBody(w, r, 256, &input) != nil {
				fail(ErrInvalidRequest)
				return
			}
			revision, pe := strconv.ParseUint(input.Revision, 10, 64)
			if pe != nil || revision == 0 || strconv.FormatUint(revision, 10) != input.Revision {
				fail(ErrInvalidRequest)
				return
			}
			view, err = ops.Archive(call, proof, route, revision)
		default:
			view, err = ops.Get(call, proof, route)
		}
		if !locationDeadline(call) {
			fail(ErrUnavailable)
			return
		}
		if err != nil {
			fail(err)
			return
		}
		def := view.Definition
		start, end, exact := def.EventWindow()
		if !exact || def.Key().Scope() != scope || !create && def.Key() != route || def.Revision() == 0 || view.Label == "" || len(view.Label) > 128 {
			fail(ErrUnavailable)
			return
		}
		lifecycle := "active"
		if def.Lifecycle() == channel.ChannelArchived {
			lifecycle = "archived"
		}
		writeJSON(w, http.StatusOK, struct {
			ID        string    `json:"eventId"`
			Label     string    `json:"label"`
			Revision  string    `json:"revision"`
			Lifecycle string    `json:"lifecycle"`
			OpensAt   time.Time `json:"opensAt"`
			ExpiresAt time.Time `json:"expiresAt"`
		}{def.Key().ID().String(), view.Label, strconv.FormatUint(def.Revision(), 10), lifecycle, start, end})
		if diagnostics != nil {
			diagnostics.TryLog(logging.Event{Module: logging.Channel, Code: logging.WorkCompleted})
		}
	}), nil
}

func parseEventRevision(raw string) (uint64, bool) {
	v, err := strconv.ParseUint(raw, 10, 64)
	return v, err == nil && strconv.FormatUint(v, 10) == raw
}

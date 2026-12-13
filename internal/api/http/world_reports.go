package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/service/report"
)

const (
	// WorldReportPath accepts one exact player report with explicit consent.
	// WorldReportPath 接收一条得到明确同意的确切玩家举报。
	WorldReportPath = "/v1/chat/world/reports"
	// WorldReportControlPath is the restricted operator API prefix, not a player route.
	// WorldReportControlPath 是受限审核接口前缀，不是玩家路由。
	WorldReportControlPath = "/v1/control/world/reports"
)

// WorldReportOperations requires distinct runtime-authenticated player and operator functions.
// WorldReportOperations 要求由运行时分别认证玩家与审核员的独立操作。
type WorldReportOperations struct {
	Route    channel.WorldChannelKey
	Submit   func(context.Context, string, report.Command) (message.ID, error)
	List     func(context.Context, string, string) (report.CasePage, error)
	Evidence func(context.Context, string, message.ID) (message.Envelope, error)
	Resolve  func(context.Context, string, message.ID, uint64, report.Disposition, message.ID) (report.Case, error)
}

// NewWorldReportHandler exposes exact owned scope with independent player and operator concurrency budgets.
// NewWorldReportHandler 公开确切自有范围，并独立限制玩家和审核员并发。
func NewWorldReportHandler(o WorldReportOperations, diagnostic SendDiagnostics) (http.Handler, error) {
	if !o.Route.Valid() || o.Submit == nil || o.List == nil || o.Evidence == nil || o.Resolve == nil {
		return nil, ErrUnavailable
	}
	submitSlots, reviewSlots := make(chan struct{}, 4), make(chan struct{}, 4)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		reject := func(err error) {
			code := writeFailure(w, worldReportError(err))
			if diagnostic != nil {
				reason := logging.NoReason
				if code == http.StatusUnauthorized || code == http.StatusNotFound {
					reason = logging.NotAllowed
				}
				diagnostic.TryLog(logging.Event{Module: logging.Channel, Code: logging.RequestRejected, Reason: reason})
			}
		}
		path := r.URL.Path
		player := path == WorldReportPath
		switch path {
		case WorldReportPath, WorldReportControlPath + "/list", WorldReportControlPath + "/evidence", WorldReportControlPath + "/resolve":
			if path != r.URL.EscapedPath() {
				reject(ErrNotFound)
				return
			}
		default:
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
		if r.URL.RawQuery != "" || r.URL.ForceQuery {
			reject(ErrInvalidRequest)
			return
		}
		var retry message.ID
		idempotency := r.Header.Values("Idempotency-Key")
		if player || path == WorldReportControlPath+"/resolve" {
			id, ok := idempotencyKey(idempotency)
			if !ok {
				reject(ErrInvalidRequest)
				return
			}
			retry, _ = message.ParseID(id)
		} else if len(idempotency) != 0 {
			reject(ErrInvalidRequest)
			return
		}
		slots := reviewSlots
		if player {
			slots = submitSlots
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.Header().Set("Retry-After", "1")
			reject(ErrRateLimited)
			return
		}
		ctx, stop := context.WithTimeout(r.Context(), 3*time.Second)
		defer stop()
		code, payload, err := serveWorldReport(ctx, w, r, o, path, raw, retry)
		if !locationDeadline(ctx) {
			reject(ErrUnavailable)
			return
		}
		if err != nil {
			reject(err)
			return
		}
		writeJSON(w, code, payload)
		if diagnostic != nil {
			diagnostic.TryLog(logging.Event{Module: logging.Channel, Code: logging.WorkCompleted})
		}
	}), nil
}

func serveWorldReport(ctx context.Context, w http.ResponseWriter, r *http.Request, o WorldReportOperations, path, raw string, retry message.ID) (int, any, error) {
	switch path {
	case WorldReportPath:
		var input struct {
			MessageID string        `json:"messageId"`
			Reason    report.Reason `json:"reason"`
			Consent   bool          `json:"consent"`
		}
		if readJSONBody(w, r, 384, &input) != nil || !input.Consent || !input.Reason.Valid() {
			return 0, nil, ErrInvalidRequest
		}
		target, err := message.ParseID(input.MessageID)
		if err != nil {
			return 0, nil, ErrInvalidRequest
		}
		id, err := o.Submit(ctx, raw, report.Command{Target: report.Reference{Route: o.Route, ID: target}, RetryKey: retry, Reason: input.Reason})
		if err == nil && id == (message.ID{}) {
			err = ErrUnavailable
		}
		return http.StatusAccepted, struct {
			ReportID string `json:"reportId"`
		}{id.String()}, err
	case WorldReportControlPath + "/list":
		var input struct {
			After string `json:"after"`
		}
		if readJSONBody(w, r, 384, &input) != nil || len(input.After) > 300 {
			return 0, nil, ErrInvalidRequest
		}
		page, err := o.List(ctx, raw, input.After)
		if err != nil {
			return 0, nil, err
		}
		if len(page.Cases) > 8 || len(page.Next) > 300 {
			return 0, nil, ErrUnavailable
		}
		rows := make([]worldReportCase, 0, len(page.Cases))
		for _, c := range page.Cases {
			if !c.Current(time.Now()) {
				return 0, nil, ErrUnavailable
			}
			rows = append(rows, reportCaseProjection(c))
		}
		return http.StatusOK, struct {
			Cases []worldReportCase `json:"cases"`
			Next  string            `json:"next,omitempty"`
		}{rows, page.Next}, nil
	case WorldReportControlPath + "/evidence":
		var input struct {
			CaseID string `json:"caseId"`
		}
		if readJSONBody(w, r, 256, &input) != nil {
			return 0, nil, ErrInvalidRequest
		}
		id, err := message.ParseID(input.CaseID)
		if err != nil {
			return 0, nil, ErrInvalidRequest
		}
		row, err := o.Evidence(ctx, raw, id)
		if err == nil && (row.ID() == (message.ID{}) || row.AcceptedAt().IsZero() || row.IsReply() || len(row.Body()) > MaxSendRequestBytes) {
			err = ErrUnavailable
		}
		return http.StatusOK, struct {
			MessageID  string    `json:"messageId"`
			Body       string    `json:"body"`
			AcceptedAt time.Time `json:"acceptedAt"`
		}{row.ID().String(), row.Body(), row.AcceptedAt()}, err
	case WorldReportControlPath + "/resolve":
		var input struct {
			CaseID      string             `json:"caseId"`
			Expected    uint64             `json:"expectedRevision"`
			Disposition report.Disposition `json:"disposition"`
		}
		if readJSONBody(w, r, 384, &input) != nil || input.Expected == 0 || !input.Disposition.Valid() {
			return 0, nil, ErrInvalidRequest
		}
		id, err := message.ParseID(input.CaseID)
		if err != nil {
			return 0, nil, ErrInvalidRequest
		}
		row, err := o.Resolve(ctx, raw, id, input.Expected, input.Disposition, retry)
		if err == nil && (!row.Current(time.Now()) || row.ID != id || row.Disposition != input.Disposition || row.Revision != 2) {
			err = ErrUnavailable
		}
		return http.StatusOK, reportCaseProjection(row), err
	}
	return 0, nil, ErrNotFound
}

type worldReportCase struct {
	CaseID      string             `json:"caseId"`
	Reason      report.Reason      `json:"reason"`
	Revision    uint64             `json:"revision"`
	OpenedAt    time.Time          `json:"openedAt"`
	ExpiresAt   time.Time          `json:"expiresAt"`
	Disposition report.Disposition `json:"disposition,omitempty"`
	ResolvedAt  *time.Time         `json:"resolvedAt,omitempty"`
}

func reportCaseProjection(c report.Case) worldReportCase {
	out := worldReportCase{CaseID: c.ID.String(), Reason: c.Reason, Revision: c.Revision,
		OpenedAt: c.OpenedAt, ExpiresAt: c.ExpiresAt, Disposition: c.Disposition}
	if !c.ResolvedAt.IsZero() {
		out.ResolvedAt = &c.ResolvedAt
	}
	return out
}

func worldReportError(err error) error {
	switch {
	case errors.Is(err, report.ErrInvalid):
		return ErrInvalidRequest
	case errors.Is(err, report.ErrNotFound):
		return ErrNotFound
	case errors.Is(err, report.ErrConflict):
		return ErrConflict
	case errors.Is(err, report.ErrUnavailable):
		return ErrUnavailable
	default:
		return err
	}
}

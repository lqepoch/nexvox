package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

// OwnBlocksPath exposes only the authenticated account's outgoing block settings.
// OwnBlocksPath 仅公开认证账户自己的主动拉黑设置。
const OwnBlocksPath = "/v1/tenants/{tenantId}/settings/blocks"

// OwnBlocksActor is a trusted credential-bound authority input, not a request DTO.
// OwnBlocksActor 是可信的凭据绑定权威输入，不是客户端请求数据。
type OwnBlocksActor struct {
	Principal  moderation.Principal
	Generation uint64
	ExpiresAt  time.Time
}

// OwnBlock contains an outgoing peer and that caller's own edge revision only.
// OwnBlock 只包含主动拉黑的对方和调用者自己的关系版本。
type OwnBlock struct {
	PeerID   string `json:"peerId"`
	Revision uint64 `json:"revision"`
}

// OwnBlocksAuthenticator resolves exact identity, pinned generation and expiry.
// OwnBlocksAuthenticator 解析确切身份、绑定的代次和有效期。
type OwnBlocksAuthenticator interface {
	AuthenticateOwnBlocks(context.Context, string) (OwnBlocksActor, error)
}

// OwnBlocksSettings reads and changes only outgoing edges for the verified owner.
// OwnBlocksSettings 只读取并变更认证拥有者的主动拉黑关系。
type OwnBlocksSettings interface {
	ListOwnBlocks(context.Context, OwnBlocksActor) ([]OwnBlock, error)
	ApplyOwnBlock(context.Context, OwnBlocksActor, moderation.Principal, moderation.AuditedCommand) (uint64, error)
}

type ownBlocksHTTP struct {
	auth     OwnBlocksAuthenticator
	settings OwnBlocksSettings
	timeout  time.Duration
	log      SendDiagnostics
}

// NewOwnBlocksHandler binds verified credentials to an existing privacy owner.
// NewOwnBlocksHandler 将可信凭据绑定到现有隐私权威服务。
func NewOwnBlocksHandler(auth OwnBlocksAuthenticator, settings OwnBlocksSettings, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	if auth == nil || settings == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return &ownBlocksHTTP{auth, settings, timeout, log}, nil
}

func (h *ownBlocksHTTP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	fail := func(err error) { recordSendResponse(h.log, writeFailure(w, err)) }
	switch r.Method {
	case http.MethodGet, http.MethodPost:
	default:
		w.Header().Set("Allow", "GET, POST")
		writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
		recordSendResponse(h.log, http.StatusMethodNotAllowed)
		return
	}
	raw, ok := bearer(r.Header.Values("Authorization"))
	if !ok {
		fail(ErrUnauthenticated)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	actor, err := h.auth.AuthenticateOwnBlocks(ctx, raw)
	switch {
	case !blocksInTime(ctx):
		fail(ErrUnavailable)
		return
	case errors.Is(err, ErrUnauthenticated):
		fail(ErrUnauthenticated)
		return
	case err != nil:
		fail(ErrUnavailable)
		return
	case actor.Principal.Subject.String() == "" || actor.Principal.Tenant.String() == "" ||
		actor.Generation == 0 || !actor.ExpiresAt.After(time.Now()):
		fail(ErrUnauthenticated)
		return
	}
	tenant, err := ownBlocksTenant(r)
	if err != nil {
		fail(err)
		return
	}
	if actor.Principal.Tenant != tenant {
		fail(ErrNotFound)
		return
	}
	if r.Method == http.MethodGet {
		h.list(ctx, w, r, actor, fail)
		return
	}
	h.apply(ctx, w, r, actor, fail)
}

func (h *ownBlocksHTTP) list(ctx context.Context, w http.ResponseWriter, r *http.Request, actor OwnBlocksActor, fail func(error)) {
	if r.ContentLength != 0 || len(r.Header.Values("Idempotency-Key")) != 0 {
		fail(ErrInvalidRequest)
		return
	}
	results, err := h.settings.ListOwnBlocks(ctx, actor)
	if !blocksInTime(ctx) || !actor.ExpiresAt.After(time.Now()) {
		fail(ErrUnavailable)
		return
	}
	if err != nil {
		fail(localBlockError(err))
		return
	}
	// Keep an empty list distinct from null, with no state about inbound edges.
	// 空列表与 null 区分，不带入向关系状态。
	if results == nil {
		results = []OwnBlock{}
	}
	writeJSON(w, http.StatusOK, struct {
		Blocks []OwnBlock `json:"blocks"`
	}{results})
	recordSendResponse(h.log, http.StatusOK)
}

func (h *ownBlocksHTTP) apply(ctx context.Context, w http.ResponseWriter, r *http.Request, actor OwnBlocksActor, fail func(error)) {
	id, ok := idempotencyKey(r.Header.Values("Idempotency-Key"))
	var payload struct {
		PeerID   string  `json:"peerId"`
		Blocked  *bool   `json:"blocked"`
		Expected *uint64 `json:"expectedRevision"`
	}
	if !ok || readJSONBody(w, r, 512, &payload) != nil || payload.Blocked == nil || payload.Expected == nil {
		fail(ErrInvalidRequest)
		return
	}
	peerID, err := moderation.ParseSubjectID(payload.PeerID)
	if err != nil {
		fail(ErrInvalidRequest)
		return
	}
	action := moderation.Unblock
	if *payload.Blocked {
		action = moderation.Block
	}
	if !blocksInTime(ctx) || !actor.ExpiresAt.After(time.Now()) {
		fail(ErrUnavailable)
		return
	}
	peer := moderation.Principal{Tenant: actor.Principal.Tenant, Subject: peerID}
	result, err := h.settings.ApplyOwnBlock(ctx, actor, peer, moderation.AuditedCommand{CommandID: id, Mutation: moderation.Mutation{
		Change: action, ExpectedRevision: *payload.Expected,
	}})
	if !blocksInTime(ctx) || !actor.ExpiresAt.After(time.Now()) {
		fail(ErrUnavailable)
		return
	}
	if err != nil || result == 0 {
		fail(localBlockError(err))
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Revision uint64 `json:"revision"`
	}{result})
	recordSendResponse(h.log, http.StatusOK)
}

func localBlockError(err error) error {
	switch {
	case errors.Is(err, moderation.ErrInvalid):
		return ErrInvalidRequest
	case errors.Is(err, moderation.ErrConflict):
		return ErrConflict
	case errors.Is(err, moderation.ErrAuditDenied):
		return ErrNotFound
	case errors.Is(err, moderation.ErrUnavailable):
		return ErrUnavailable
	default:
		return err
	}
}

func blocksInTime(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ok && ctx.Err() == nil && time.Now().Before(deadline)
}

func ownBlocksTenant(r *http.Request) (channel.TenantID, error) {
	path := r.URL.Path
	if len(path) > len("/v1/tenants//settings/blocks")+channel.MaxIDBytes || path != r.URL.EscapedPath() {
		return channel.TenantID{}, ErrNotFound
	}
	p := strings.SplitN(path, "/", 7)
	if len(p) != 6 || p[0] != "" || p[1] != "v1" || p[2] != "tenants" || p[4] != "settings" || p[5] != "blocks" {
		return channel.TenantID{}, ErrNotFound
	}
	tenant, err := channel.ParseTenantID(p[3])
	if err != nil || r.URL.RawQuery != "" || r.URL.ForceQuery {
		return channel.TenantID{}, ErrInvalidRequest
	}
	return tenant, nil
}

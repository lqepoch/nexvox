package centrifuge

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	selfConnectionSurvey = "nexvox_self_connections_v1"
	maxConnectionNodes   = 8
	maxNodeConnections   = 8
	maxSelfControlBytes  = 1024
)

type connectionControl struct {
	node         *upstream.Node
	key          [32]byte
	active       chan struct{}
	remote       chan struct{}
	rosterLocal  chan struct{}
	rosterRemote chan struct{}
	closed       atomic.Bool
}

type selfConnectionRequest struct {
	Tenant     string `json:"tenant"`
	Account    string `json:"account"`
	Character  string `json:"character"`
	World      string `json:"world"`
	Generation uint64 `json:"generation"`
	Revision   uint64 `json:"revision"`
	Deadline   int64  `json:"deadline"`
	Target     string `json:"target,omitempty"`
}

type selfConnectionReply struct {
	Handles []sessionregistry.ConnectionView `json:"handles,omitempty"`
	Partial bool                             `json:"partial,omitempty"`
	Found   bool                             `json:"found,omitempty"`
}

func newConnectionControl(node *upstream.Node, eventRoster bool) *connectionControl {
	cc := &connectionControl{node: node, active: make(chan struct{}, 4), remote: make(chan struct{}, 8)}
	if eventRoster {
		cc.rosterLocal, cc.rosterRemote = make(chan struct{}, 2), make(chan struct{}, 4)
	}
	_, _ = rand.Read(cc.key[:])
	node.OnSurvey(func(event upstream.SurveyEvent, reply upstream.SurveyCallback) {
		if event.Op == eventRosterSurvey && eventRoster {
			select {
			case cc.rosterRemote <- struct{}{}:
				defer func() { <-cc.rosterRemote }()
				reply(cc.serveRosterObservation(event.Data))
			default:
				reply(upstream.SurveyReply{Code: 1})
			}
			return
		}
		if cc.closed.Load() || event.Op != selfConnectionSurvey || len(event.Data) > maxSelfControlBytes {
			reply(upstream.SurveyReply{Code: 1})
			return
		}
		var req selfConnectionRequest
		if jsonv2.Unmarshal(event.Data, &req, jsonv2.RejectUnknownMembers(true)) != nil || !req.valid(time.Now()) {
			reply(upstream.SurveyReply{Code: 1})
			return
		}
		if req.Target == "" {
			reply(encodeConnectionReply(cc.local(req)))
			return
		}
		select {
		case cc.remote <- struct{}{}:
			go func() {
				defer func() { <-cc.remote }()
				reply(encodeConnectionReply(cc.local(req)))
			}()
		default:
			reply(upstream.SurveyReply{Code: 1})
		}
	})
	return cc
}

func encodeConnectionReply(out selfConnectionReply) upstream.SurveyReply {
	data, err := json.Marshal(out)
	if err != nil || len(data) > maxSelfControlBytes {
		return upstream.SurveyReply{Code: 1}
	}
	return upstream.SurveyReply{Data: data}
}

// HasSelfConnectionControl identifies protected hosts connected to their native broker.
// HasSelfConnectionControl 判断受保护主机是否连接了原生中间件。
func (a *Adapter) HasSelfConnectionControl() bool {
	return a != nil && a.connections != nil
}

func (r selfConnectionRequest) valid(now time.Time) bool {
	tenant, te := channel.ParseTenantID(r.Tenant)
	world, we := channel.ParseWorldID(r.World)
	account, ae := identity.ParseUserID(r.Account)
	character, ce := message.ParseID(r.Character)
	d := time.UnixMilli(r.Deadline)
	return te == nil && we == nil && ae == nil && ce == nil && tenant.String() == r.Tenant && world.String() == r.World &&
		account.String() == r.Account && character.String() == r.Character && r.Generation > 0 && r.Revision > 0 &&
		now.Before(d) && !d.After(now.Add(2*time.Second)) &&
		(r.Target == "" || sessionregistry.ValidConnectionReference(r.Target))
}

func (r selfConnectionRequest) matches(a identity.ProtectedActor) bool {
	return r.Tenant == a.Tenant.String() && r.Account == a.Account.String() &&
		r.Character == a.Character.String() && r.World == a.World.String() &&
		r.Generation == uint64(a.Generation) && r.Revision == a.Revision
}

func observedControlPeer(peer *upstream.Client, request selfConnectionRequest) (connectionSubject, bool) {
	if peer == nil {
		return connectionSubject{}, false
	}
	subject, ok := peer.Context().Value(subjectKey{}).(connectionSubject)
	first, sealed := subject.reference.Initial()
	if !ok || !sealed || peer.Context().Err() != nil || !time.Now().Before(first.ExpiresAt) ||
		!request.matches(first.Actor) || subject.delivery == nil || !subject.delivery.registration.Load().LocallyFresh() ||
		subject.connectedAt.IsZero() {
		return connectionSubject{}, false
	}
	return subject, true
}

func (c *connectionControl) local(req selfConnectionRequest) selfConnectionReply {
	if c.closed.Load() {
		return selfConnectionReply{Partial: true}
	}
	var out selfConnectionReply
	user := namespacedUserID(Subject{TenantID: req.Tenant, UserID: req.Character})
	for _, peer := range c.node.Hub().UserConnections(user) {
		subject, ok := observedControlPeer(peer, req)
		if !ok {
			continue
		}
		first, _ := subject.reference.Initial()
		reg := subject.delivery.registration.Load()

		ref := c.reference(first.Actor, peer.ID())
		if req.Target != "" {
			if hmac.Equal([]byte(req.Target), []byte(ref)) {
				deadline := time.UnixMilli(req.Deadline)
				check, cancel := context.WithDeadline(peer.Context(), deadline)
				revalidated, err := subject.reference.Revalidate(check)
				if err != nil || check.Err() != nil || !req.matches(revalidated.Actor) || !reg.LocallyFresh() {
					cancel()
					out.Partial = !errors.Is(err, identity.ErrUnauthenticated)
					return out
				}
				cancel()
				if !c.closed.Load() && time.Now().Before(deadline) && subject.delivery.selfCloseRequested.CompareAndSwap(false, true) {
					peer.Disconnect()
				}
				out.Found = subject.delivery.selfCloseRequested.Load()
				out.Partial = !out.Found
				return out
			}
			continue
		}
		if len(out.Handles) == maxNodeConnections {
			out.Partial = true
			continue
		}
		out.Handles = append(out.Handles, sessionregistry.ConnectionView{Reference: ref, ConnectedAt: subject.connectedAt})
	}
	sortViews(out.Handles)
	return out
}

func (c *connectionControl) reference(actor identity.ProtectedActor, client string) string {
	mac := hmac.New(sha256.New, c.key[:])
	_, _ = mac.Write([]byte("self-connection/v1\x00" + actor.Tenant.String() + "\x00" + actor.Account.String() + "\x00" + actor.Character.String() + "\x00" + actor.World.String() + "\x00" + strconv.FormatUint(uint64(actor.Generation), 10) + "\x00" + strconv.FormatUint(actor.Revision, 10) + "\x00" + client))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (c *connectionControl) connectData(actor identity.ProtectedActor, client string) []byte {
	data, _ := json.Marshal(struct {
		SelfConnectionRef string `json:"selfConnectionRef"`
	}{c.reference(actor, client)})
	return data
}

func sortViews(rows []sessionregistry.ConnectionView) {
	slices.SortFunc(rows, func(a, b sessionregistry.ConnectionView) int { return strings.Compare(a.Reference, b.Reference) })
}

// SelfConnections lists the caller's currently observed chat connections, not gameplay presence.
// SelfConnections 列出当前观测到的调用方聊天连接，不代表游戏在线状态。
func (a *Adapter) SelfConnections(ctx context.Context, ref identity.SessionReference, limit int, after string) (sessionregistry.InventoryPage, error) {
	if limit < 1 || limit > sessionregistry.MaxInventoryPage || after != "" && !sessionregistry.ValidConnectionReference(after) {
		return sessionregistry.InventoryPage{}, sessionregistry.ErrInvalid
	}
	rows, partial, _, err := a.selfConnections(ctx, ref, "")
	if err != nil {
		return sessionregistry.InventoryPage{}, err
	}
	page := sessionregistry.InventoryPage{Connections: []sessionregistry.ConnectionView{}, Partial: partial}
	for _, id := range rows {
		if id.Reference <= after {
			continue
		}
		if len(page.Connections) == limit {
			if !partial {
				page.Next = page.Connections[len(page.Connections)-1].Reference
			}
			return page, nil
		}
		page.Connections = append(page.Connections, id)
	}
	return page, nil
}

// RequestSelfDisconnect requests closure of one exact owned socket, not bearer revocation.
// RequestSelfDisconnect 请求关闭一个确切自有套接字，不撤销身份令牌。
func (a *Adapter) RequestSelfDisconnect(ctx context.Context, ref identity.SessionReference, handle string) error {
	if !sessionregistry.ValidConnectionReference(handle) {
		return sessionregistry.ErrConnectionNotFound
	}
	_, partial, found, err := a.selfConnections(ctx, ref, handle)
	if err != nil {
		return err
	}
	if found {
		return nil
	}
	if partial {
		return sessionregistry.ErrUnavailable
	}
	return sessionregistry.ErrConnectionNotFound
}

func (a *Adapter) selfConnections(ctx context.Context, ref identity.SessionReference, target string) ([]sessionregistry.ConnectionView, bool, bool, error) {
	if a == nil || a.connections == nil || ctx == nil || ctx.Err() != nil || a.draining.Load() {
		return nil, false, false, sessionregistry.ErrUnavailable
	}
	cc := a.connections
	select {
	case cc.active <- struct{}{}:
		defer func() { <-cc.active }()
	default:
		return nil, false, false, sessionregistry.ErrUnavailable
	}
	active, err := ref.Revalidate(ctx)
	if err != nil {
		return nil, false, false, err
	}
	before, err := cc.node.Info()
	if err != nil || len(before.Nodes) == 0 || len(before.Nodes) > maxConnectionNodes {
		return nil, false, false, sessionregistry.ErrUnavailable
	}
	bounded, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
	defer cancel()
	deadline, _ := bounded.Deadline()
	if active.ExpiresAt.Before(deadline) {
		deadline = active.ExpiresAt
	}
	req := selfConnectionRequest{Tenant: active.Actor.Tenant.String(), Account: active.Actor.Account.String(),
		Character: active.Actor.Character.String(), World: active.Actor.World.String(), Generation: uint64(active.Actor.Generation),
		Revision: active.Actor.Revision, Deadline: deadline.UnixMilli(), Target: target}
	if !req.valid(time.Now()) {
		return nil, false, false, identity.ErrUnauthenticated
	}
	ids := knownConnectionNodes(before)
	rows := []sessionregistry.ConnectionView{}
	var partial, found bool
	for _, id := range ids {
		if bounded.Err() != nil || (target != "" && found) {
			partial = partial || !found
			break
		}
		perNode, stop := context.WithTimeout(bounded, 200*time.Millisecond)
		nodeDeadline, _ := perNode.Deadline()
		perPeer := req
		if nodeDeadline.UnixMilli() < perPeer.Deadline {
			perPeer.Deadline = nodeDeadline.UnixMilli()
		}
		payload, marshalErr := json.Marshal(perPeer)
		if marshalErr != nil {
			stop()
			return nil, false, false, sessionregistry.ErrUnavailable
		}
		replies, err := cc.node.Survey(perNode, selfConnectionSurvey, payload, id)
		stop()
		result, ok := replies[id]
		var remote selfConnectionReply
		if err != nil || !ok || len(replies) != 1 || result.Code != 0 || len(result.Data) > maxSelfControlBytes ||
			jsonv2.Unmarshal(result.Data, &remote, jsonv2.RejectUnknownMembers(true)) != nil || len(remote.Handles) > maxNodeConnections ||
			target != "" && len(remote.Handles) != 0 || target == "" && remote.Found ||
			slices.ContainsFunc(remote.Handles, func(v sessionregistry.ConnectionView) bool {
				return !sessionregistry.ValidConnectionReference(v.Reference) || v.ConnectedAt.IsZero()
			}) {
			partial = true
			continue
		}
		partial = partial || remote.Partial
		found = found || remote.Found
		rows = append(rows, remote.Handles...)
	}
	after, err := cc.node.Info()
	partial = partial || err != nil || !slices.Equal(ids, knownConnectionNodes(after))
	still, err := ref.Revalidate(ctx)
	if err != nil || still.Actor != active.Actor || a.draining.Load() || ctx.Err() != nil {
		if errors.Is(err, identity.ErrUnauthenticated) || err == nil && still.Actor != active.Actor {
			return nil, false, false, identity.ErrUnauthenticated
		}
		return nil, false, false, sessionregistry.ErrUnavailable
	}
	sortViews(rows)
	return slices.CompactFunc(rows, func(a, b sessionregistry.ConnectionView) bool { return a.Reference == b.Reference }), partial, found, nil
}

func knownConnectionNodes(data upstream.Info) []string {
	out := make([]string, 0, len(data.Nodes))
	for _, entry := range data.Nodes {
		out = append(out, entry.UID)
	}
	slices.Sort(out)
	return out
}

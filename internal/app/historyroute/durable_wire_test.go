package historyroute

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/lqepoch/nexvox/api/proto/nexvox/v1"
	"github.com/lqepoch/nexvox/internal/api/contract"
	grpcapi "github.com/lqepoch/nexvox/internal/api/grpc"
	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
	"github.com/lqepoch/nexvox/internal/service/history"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type durableWireFixture struct {
	route                   channel.WorldChannelKey
	scope                   durablehistory.Scope
	records                 []durablehistory.Candidate
	revision                atomic.Uint64
	pointers, bodies        atomic.Int32
	revokeOnHydrate, revoke atomic.Bool
}

func (f *durableWireFixture) Authorize(_ context.Context, a history.Actor, r channel.WorldChannelKey) (durablehistory.Scope, error) {
	if a.Subject != "member" || a.Tenant != f.route.Tenant() || r != f.route || f.revoke.Load() {
		return durablehistory.Scope{}, history.ErrNotFound
	}
	s := f.scope
	s.Binding.Revision = f.revision.Load()
	return s, nil
}
func (f *durableWireFixture) Recheck(ctx context.Context, a history.Actor, s durablehistory.Scope, ids []durablehistory.Candidate) (durablehistory.Scope, error) {
	for _, id := range ids {
		if id != f.records[0] && id != f.records[1] {
			return durablehistory.Scope{}, history.ErrNotFound
		}
	}
	return f.Authorize(ctx, a, s.Route)
}
func (f *durableWireFixture) Candidates(_ context.Context, s durablehistory.Scope, _ history.Filter, a history.Anchor, size uint32) ([]durablehistory.Candidate, error) {
	f.pointers.Add(1)
	if s.Route != f.route || size != 1 {
		return nil, history.ErrUnavailable
	}
	if a.ID == f.records[0].ID {
		return f.records[1:], nil
	}
	if a.ID.String() != "" {
		return nil, history.ErrUnavailable
	}
	return f.records, nil
}
func (f *durableWireFixture) Hydrate(_ context.Context, r channel.WorldChannelKey, ids []durablehistory.Candidate) ([]message.Envelope, error) {
	f.bodies.Add(1)
	if r != f.route {
		return nil, history.ErrUnavailable
	}
	rows := make([]message.Envelope, len(ids))
	for i, id := range ids {
		v, err := message.NewEnvelope(id.ID, "synthetic protected body", id.AcceptedAt)
		if err != nil {
			return nil, err
		}
		rows[i] = v
	}
	if f.revokeOnHydrate.Load() {
		f.revoke.Store(true)
	}
	return rows, nil
}

type durableReaderPort struct{ r *durablehistory.Reader }

func (p durableReaderPort) ReadDurableHistory(ctx context.Context, q history.DurableQuery) (history.DurablePage, error) {
	v, err := p.r.Read(ctx, durablehistory.Request{Actor: q.Actor, Route: q.Route, Window: q.Window, After: q.After,
		PageSize: uint32(q.Limit - 1), Continuation: durablehistory.Binding(q.Prior)})
	return history.DurablePage{Messages: v.Messages, Next: history.AuthorityBinding(v.Binding)}, err
}

type durableWireDiagnostics struct {
	mu     sync.Mutex
	events []logging.Event
}

func (d *durableWireDiagnostics) TryLog(event logging.Event) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.events = append(d.events, event)
}

func (d *durableWireDiagnostics) snapshot() []logging.Event {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.events)
}

type rejectFixtureSend struct{}

func (rejectFixtureSend) SendMessage(context.Context, grpcapi.SendCommand) (grpcapi.SendReceipt, error) {
	return grpcapi.SendReceipt{}, grpcapi.Failure(contract.Unavailable)
}

func loopbackDurableGRPC(t *testing.T, actor history.Actor, p grpcapi.Historian) (pb.MessageServiceClient, context.Context) {
	t.Helper()
	bind, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bind.Close() })
	server, err := grpcapi.NewServer(grpcIdentity(func(_ context.Context, token string) (grpcapi.Actor, error) {
		if token != fixtureBearer {
			return grpcapi.Actor{}, grpcapi.Failure(contract.Unauthenticated)
		}
		return grpcapi.Actor{Tenant: actor.Tenant, Subject: actor.Subject}, nil
	}), rejectFixtureSend{}, p, grpcapi.Config{Timeout: time.Second, DefaultPageSize: 1, MaxPageSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(bind) }()
	t.Cleanup(func() {
		server.Stop()
		select {
		case err := <-served:
			if err != nil && err != grpc.ErrServerStopped {
				t.Error(err)
			}
		case <-time.After(fixtureBudget):
			t.Error("gRPC fixture failed to stop")
		}
	})
	link, err := grpc.NewClient("passthrough:///"+bind.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = link.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), fixtureBudget)
	t.Cleanup(cancel)
	return pb.NewMessageServiceClient(link), metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+fixtureBearer)
}

func TestDurableHistoryAcrossRealLoopbackTransports(t *testing.T) {
	target := scope(t, "tenant-a", "shared")
	other := scope(t, "tenant-b", "shared")
	missing := scope(t, "tenant-a", "missing")
	actor := history.Actor{Tenant: target.Tenant(), Subject: "member"}
	now := time.Unix(1800000000, 0).UTC()
	newID, _ := message.ParseID("newer")
	oldID, _ := message.ParseID("older")
	f := &durableWireFixture{route: target, scope: durablehistory.Scope{Route: target, Binding: durablehistory.Binding{Epoch: 1},
		Retained: history.Filter{From: now.Add(-time.Hour), Through: now}},
		records: []durablehistory.Candidate{{ID: newID, AcceptedAt: now.Add(-time.Second)}, {ID: oldID, AcceptedAt: now.Add(-2 * time.Second)}}}
	f.revision.Store(1)
	clock := func() time.Time { return now }
	reader, err := durablehistory.New([]channel.WorldChannelKey{target}, f, f, f, clock)
	if err != nil {
		t.Fatal(err)
	}
	s, err := history.NewDurable(historyPolicy(func(ctx context.Context, a history.Actor, r channel.WorldChannelKey) error {
		_, err := f.Authorize(ctx, a, r)
		return err
	}), durableReaderPort{reader}, history.Config{Now: clock, DefaultPageSize: 1, MaxPageSize: 8, Timeout: time.Second, CursorTTL: time.Minute,
		CursorKey: bytes.Repeat([]byte{0x92}, 32)}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	diagnostics := &durableWireDiagnostics{}
	adapters := &Adapters{service: s, diagnostics: diagnostics}
	rest := startREST(t, actor, adapters.REST())
	client, ctx := loopbackDurableGRPC(t, actor, adapters.GRPC())
	grpcList := func(route channel.WorldChannelKey, token string) (*pb.ListMessagesResponse, error) {
		return client.ListMessages(ctx, &pb.ListMessagesRequest{Channel: pbScope(route), PageSize: 1, PageToken: token})
	}
	restList := func(route channel.WorldChannelKey, token string) (int, []byte) {
		return fetchREST(t, rest, route, fixtureBearer, token)
	}

	code, body := restList(target, "")
	first := decodeREST(t, code, body)
	if len(first.Messages) != 1 || first.Messages[0].ID != newID.String() || first.Next == "" {
		t.Fatalf("invalid first REST page: %+v", first)
	}
	// Same actor and route, still authorized; only the canonical page size
	// differs. Reject before reading pointers or bodies, without consuming the cursor.
	// 主体与路由仍获授权，仅规范分页大小变化。须在读取指针或正文前拒绝，不消耗游标。
	pointerBeforeResize, bodyBeforeResize := f.pointers.Load(), f.bodies.Load()
	resizedGRPC, resizeErr := client.ListMessages(ctx, &pb.ListMessagesRequest{Channel: pbScope(target), PageSize: 2, PageToken: first.Next})
	resizeStatus := status.Convert(resizeErr)
	if resizedGRPC != nil || resizeStatus.Code() != codes.InvalidArgument ||
		resizeStatus.Message() != "invalid_request" || len(resizeStatus.Details()) != 0 ||
		f.pointers.Load() != pointerBeforeResize || f.bodies.Load() != bodyBeforeResize {
		t.Fatalf("REST cursor with resized gRPC request returned wrong status or reached storage: %s", resizeStatus.Code())
	}
	viaGRPC, err := grpcList(target, first.Next)
	if err != nil || len(viaGRPC.GetMessages()) != 1 || viaGRPC.GetMessages()[0].GetMessageId().GetValue() != oldID.String() {
		t.Fatalf("REST to gRPC: %v", err)
	}
	gFirst, err := grpcList(target, "")
	if err != nil || len(gFirst.GetMessages()) != 1 || gFirst.GetNextPageToken() == "" {
		t.Fatalf("first gRPC page: %v", err)
	}
	pointerBeforeResize, bodyBeforeResize = f.pointers.Load(), f.bodies.Load()
	resizedCode, resizedBody := fetchRESTWithSize(t, rest, target, fixtureBearer, gFirst.GetNextPageToken(), 2)
	if resizedCode != http.StatusBadRequest || string(resizedBody) != "{\"reason\":\"invalid_request\",\"retry\":\"no_retry\"}\n" ||
		f.pointers.Load() != pointerBeforeResize || f.bodies.Load() != bodyBeforeResize {
		t.Fatalf("gRPC cursor with resized REST request returned wrong status or reached storage: %d", resizedCode)
	}
	code, body = restList(target, gFirst.GetNextPageToken())
	next := decodeREST(t, code, body)
	if len(next.Messages) != 1 || next.Messages[0].ID != oldID.String() || next.Next != "" {
		t.Fatalf("gRPC to REST: %+v", next)
	}

	pointers, bodies := f.pointers.Load(), f.bodies.Load()
	hiddenCode, hiddenBody := restList(other, first.Next)
	_, hiddenGRPC := grpcList(other, gFirst.GetNextPageToken())
	if status.Code(hiddenGRPC) != codes.NotFound || hiddenCode != http.StatusNotFound {
		t.Fatalf("cross-tenant concealment: REST %d, gRPC %v", hiddenCode, hiddenGRPC)
	}
	// These fail after transport admission; their diagnostic must be identical to a revoked page.
	// 这些失败发生于协议准入之后，诊断必须与读取被撤销的历史页相同。
	if foundCode, foundBody := restList(missing, ""); foundCode != hiddenCode || !bytes.Equal(foundBody, hiddenBody) {
		t.Fatalf("same-tenant absence differs from hidden REST response: %d", foundCode)
	}
	if _, absent := grpcList(missing, ""); status.Code(absent) != codes.NotFound || status.Convert(absent).Message() != status.Convert(hiddenGRPC).Message() {
		t.Fatalf("same-tenant absence differs from hidden gRPC response: %v", absent)
	}
	f.revision.Store(2)
	code, body = restList(target, gFirst.GetNextPageToken())
	if _, err := grpcList(target, first.Next); status.Code(err) != codes.InvalidArgument || code != http.StatusBadRequest ||
		strings.Contains(string(body), "synthetic protected body") || f.pointers.Load() != pointers || f.bodies.Load() != bodies {
		t.Fatalf("stale continuation reached storage or exposed failure: REST %d, gRPC %v", code, err)
	}

	f.revokeOnHydrate.Store(true)
	code, body = restList(target, "")
	if code != http.StatusNotFound || !bytes.Equal(body, hiddenBody) {
		t.Fatalf("REST post-hydration differs from hidden response: %d", code)
	}
	f.revoke.Store(false)
	p, err := grpcList(target, "")
	if p != nil || status.Code(err) != codes.NotFound || status.Convert(err).Message() != status.Convert(hiddenGRPC).Message() || strings.Contains(err.Error(), "synthetic protected body") {
		t.Fatalf("gRPC post-hydration not concealed: %v", err)
	}
	if f.pointers.Load() != pointers+2 || f.bodies.Load() != bodies+2 {
		t.Fatal("revocation did not actually happen after both hydration calls")
	}

	complete := logging.Event{Module: logging.Message, Code: logging.WorkCompleted}
	invalid := logging.Event{Module: logging.Message, Code: logging.RequestRejected, Reason: logging.InvalidInput}
	concealed := logging.Event{Module: logging.Message, Code: logging.RequestRejected, Reason: logging.NotAllowed}
	// Cross-tenant requests stop in transport and generate no application outcome.
	// 跨租户请求止于协议层，不产生应用结果。
	want := []logging.Event{complete, invalid, complete, complete, invalid, complete,
		concealed, concealed, invalid, invalid, concealed, concealed}
	if got := diagnostics.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("unowned, duplicate or distinguishable history diagnostic: got %+v want %+v", got, want)
	}
}

func TestHistoryDiagnosticDoesNotReportOrRecoverPanic(t *testing.T) {
	target := scope(t, "tenant-a", "shared")
	actor := history.Actor{Tenant: target.Tenant(), Subject: "member"}
	now := time.Unix(1800000000, 0).UTC()
	clock := func() time.Time { return now }
	fixture := &durableWireFixture{}
	reader, err := durablehistory.New([]channel.WorldChannelKey{target}, fixture, fixture, fixture, clock)
	if err != nil {
		t.Fatal(err)
	}
	panicMarker := new(int)
	service, err := history.NewDurable(historyPolicy(func(context.Context, history.Actor, channel.WorldChannelKey) error {
		panic(panicMarker)
	}), durableReaderPort{reader}, history.Config{Now: clock, DefaultPageSize: 1, MaxPageSize: 8,
		Timeout: time.Second, CursorTTL: time.Minute, CursorKey: bytes.Repeat([]byte{0x92}, 32)}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	diagnostics := &durableWireDiagnostics{}
	app := &Adapters{service: service, diagnostics: diagnostics}
	defer func() {
		if got := recover(); got != panicMarker {
			t.Errorf("history wrapper swallowed or changed panic: %v", got)
		}
		if got := diagnostics.snapshot(); len(got) != 0 {
			t.Errorf("panic emitted an application outcome: %+v", got)
		}
	}()
	_, _ = app.list(t.Context(), actor.Tenant, actor.Subject, target, 1, "", history.Filter{})
}

func TestHistoryUnavailableDiagnosticDoesNotAttributeProviderFailure(t *testing.T) {
	got := historyDiagnostic(contract.Unavailable)
	if want := (logging.Event{Module: logging.Message, Code: logging.RequestRejected}); got != want {
		t.Fatalf("unavailable attributed to a particular failure: %+v", got)
	}
}

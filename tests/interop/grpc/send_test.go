package grpcinterop_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/lqepoch/nexvox/api/proto/nexvox/v1"
	"github.com/lqepoch/nexvox/internal/api/contract"
	grpcapi "github.com/lqepoch/nexvox/internal/api/grpc"
	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

const capability = "synthetic-grpc-interop-token"
const body = "真实链路 😀"
const key = "fixture-replay"
const budget = 3 * time.Second

type fixtureActorKey struct{}

type fixtureAuthority struct {
	actor send.VerifiedActor
	route channel.WorldChannelKey
	allow atomic.Bool
	calls atomic.Int64
}

func (a *fixtureAuthority) Resolve(ctx context.Context, key channel.WorldChannelKey) (authorization.Snapshot, error) {
	a.calls.Add(1)
	if err := ctx.Err(); err != nil {
		return authorization.Snapshot{}, err
	}
	who, ok := ctx.Value(fixtureActorKey{}).(send.VerifiedActor)
	if !ok || who != a.actor || key != a.route {
		return authorization.Snapshot{}, nil
	}
	return authorization.Snapshot{
		ActorTenant: who.Tenant, Channel: key, Member: a.allow.Load(),
		Policy: authorization.Policy{
			Allowed:            []authorization.Action{authorization.Subscribe, authorization.Publish},
			RequiresMembership: []authorization.Action{authorization.Subscribe, authorization.Publish},
		},
	}, nil
}

type policyPort struct{ gate authorization.Gate }

func (p policyPort) AuthorizeSend(ctx context.Context, actor send.VerifiedActor, route channel.WorldChannelKey) error {
	return p.gate.Check(context.WithValue(ctx, fixtureActorKey{}, actor), route, authorization.Publish)
}

type identityPort struct{ actor send.VerifiedActor }

func (p identityPort) Authenticate(ctx context.Context, raw string) (grpcapi.Actor, error) {
	if err := ctx.Err(); err != nil {
		return grpcapi.Actor{}, err
	}
	if raw != capability {
		return grpcapi.Actor{}, grpcapi.Failure(contract.Unauthenticated)
	}
	return grpcapi.Actor{Tenant: p.actor.Tenant, Subject: p.actor.Subject}, nil
}

type sendPort struct{ service *send.Service }

func (p sendPort) SendMessage(ctx context.Context, command grpcapi.SendCommand) (grpcapi.SendReceipt, error) {
	// The port maps DTOs only. Acceptance, idempotency and outbox commits are real.
	// 端口只映射数据类型；接收、幂等和发件箱提交均走真实实现。
	result, err := p.service.Send(ctx, send.VerifiedActor{Tenant: command.Actor.Tenant, Subject: command.Actor.Subject},
		send.Command{Route: command.Channel, IdempotencyKey: command.IdempotencyKey, Body: command.Body})
	switch {
	case err == nil:
		return grpcapi.SendReceipt{ID: result.MessageID, Delivery: result.Delivery}, nil
	case errors.Is(err, send.ErrInvalid):
		return grpcapi.SendReceipt{}, grpcapi.Failure(contract.Invalid)
	case errors.Is(err, send.ErrDenied):
		return grpcapi.SendReceipt{}, grpcapi.Failure(contract.Denied)
	case errors.Is(err, send.ErrConflict):
		return grpcapi.SendReceipt{}, grpcapi.Failure(contract.Conflict)
	default:
		return grpcapi.SendReceipt{}, grpcapi.Failure(contract.Unavailable)
	}
}

type disabledHistory struct{}

func (disabledHistory) ListMessages(context.Context, grpcapi.HistoryQuery) (grpcapi.HistoryPage, error) {
	return grpcapi.HistoryPage{}, grpcapi.Failure(contract.Unavailable)
}

func makeScope(t *testing.T, tenantName string) channel.WorldChannelKey {
	t.Helper()
	tenant, a := channel.ParseTenantID(tenantName)
	world, b := channel.ParseWorldID("world-a")
	id, c := channel.ParseChannelID("general")
	if err := errors.Join(a, b, c); err != nil {
		t.Fatal(err)
	}
	scope, err := channel.NewWorldChannelKey(tenant, world, id)
	if err != nil {
		t.Fatal(err)
	}
	return scope
}

func request(scope channel.WorldChannelKey, text string) *pb.SendMessageRequest {
	return &pb.SendMessageRequest{Channel: &pb.WorldChannel{
		TenantId:  &pb.TenantId{Value: scope.Tenant().String()},
		WorldId:   &pb.WorldId{Value: scope.World().String()},
		ChannelId: &pb.ChannelId{Value: scope.Channel().String()},
	}, IdempotencyKey: key, Body: text}
}

func connectGRPC(t *testing.T, auth grpcapi.Authenticator, sender grpcapi.Sender) pb.MessageServiceClient {
	t.Helper()
	server, err := grpcapi.NewServer(auth, sender, disabledHistory{},
		grpcapi.Config{Timeout: time.Second, DefaultPageSize: 20, MaxPageSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(64 * 1024)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		select {
		case <-done:
		case <-time.After(budget):
			t.Error("in-memory grpc stack did not stop")
		}
	})
	conn, err := grpc.NewClient("passthrough:///local-nexvox-interop",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewMessageServiceClient(conn)
}

type frame struct {
	ID    int             `json:"id"`
	Error json.RawMessage `json:"error"`
	Push  *struct {
		Channel string `json:"channel"`
		Pub     *struct {
			Data json.RawMessage `json:"data"`
		} `json:"pub"`
	} `json:"push"`
}

func next(t *testing.T, ws *websocket.Conn) frame {
	t.Helper()
	if err := ws.SetReadDeadline(time.Now().Add(budget)); err != nil {
		t.Fatal(err)
	}
	var reply frame
	if err := ws.ReadJSON(&reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

func subscribe(t *testing.T, realtime *centrifuge.Adapter, scope channel.WorldChannelKey) (*websocket.Conn, string) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: realtime, ReadHeaderTimeout: budget, ReadTimeout: budget, WriteTimeout: budget}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Error("HTTP shutdown:", err)
			_ = server.Close()
		}
		select {
		case err := <-done:
			if !errors.Is(err, http.ErrServerClosed) {
				t.Error("WebSocket fixture serve:", err)
			}
		case <-ctx.Done():
			t.Error("WebSocket fixture listener did not stop")
		}
	})
	dial := websocket.Dialer{HandshakeTimeout: budget}
	ws, _, err := dial.DialContext(t.Context(), "ws://"+listener.Addr().String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	topic, err := centrifuge.WorldTopic(scope)
	if err != nil {
		t.Fatal(err)
	}
	for i, command := range []map[string]any{
		{"id": 1, "connect": map[string]string{"token": capability}},
		{"id": 2, "subscribe": map[string]string{"channel": topic}},
	} {
		if err := ws.SetWriteDeadline(time.Now().Add(budget)); err != nil {
			t.Fatal(err)
		}
		if err := ws.WriteJSON(command); err != nil {
			t.Fatal(err)
		}
		got := next(t, ws)
		if got.ID != i+1 || len(got.Error) != 0 {
			t.Fatalf("real WebSocket command %d failed: %+v", i, got)
		}
	}
	return ws, topic
}

func expectCode(t *testing.T, err error, code codes.Code, reason contract.Reason) {
	t.Helper()
	got := status.Convert(err)
	if got.Code() != code || got.Message() != string(reason) {
		t.Fatalf("public gRPC result = %s %q; want %s %q", got.Code(), got.Message(), code, reason)
	}
}

func TestActualGRPCSendReplayAndCentrifugePublication(t *testing.T) {
	scope := makeScope(t, "tenant-a")
	foreign := makeScope(t, "tenant-b")
	actor := send.VerifiedActor{Tenant: scope.Tenant(), Subject: "fixture-user"}
	now := time.Date(2026, 12, 11, 12, 0, 0, 7, time.UTC)
	repo, err := memory.NewRepository(memory.Config{MaxRecords: 16, MaxAttempts: 2, Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	appender, err := send.NewMemoryAppender(repo)
	if err != nil {
		t.Fatal(err)
	}
	authority := &fixtureAuthority{actor: actor, route: scope}
	authority.allow.Store(true)
	gate, err := authorization.New(authority, 250*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	var sequence atomic.Int64
	service, err := send.New(policyPort{gate}, appender, send.Config{
		Timeout: time.Second, Now: func() time.Time { return now },
		NewID: func(context.Context) (message.ID, error) {
			return message.ParseID(fmt.Sprintf("grpc-fixture-%d", sequence.Add(1)))
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	realtime, err := centrifuge.New(centrifuge.Config{
		Authenticate: func(_ context.Context, token string) (centrifuge.Subject, error) {
			if token != capability {
				return centrifuge.Subject{}, errors.New("invalid synthetic capability")
			}
			return centrifuge.Subject{TenantID: actor.Tenant.String(), UserID: actor.Subject,
				ExpiresAt: time.Now().Add(time.Minute)}, nil
		},
		AuthorizeSubscribe: func(ctx context.Context, subject centrifuge.Subject, target channel.WorldChannelKey) error {
			if subject.TenantID != actor.Tenant.String() || subject.UserID != actor.Subject {
				return authorization.ErrDenied
			}
			return gate.Check(context.WithValue(ctx, fixtureActorKey{}, actor), target, authorization.Subscribe)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		if err := realtime.Shutdown(ctx); err != nil {
			t.Error("realtime shutdown:", err)
		}
	})
	outbox, err := dispatch.New(repo.DispatchOutbox(), realtime, dispatch.Config{
		Tenant: scope.Tenant(), WorkerID: "grpc-fixture-worker", BatchSize: 4,
		Lease: time.Second, PublishTimeout: time.Millisecond * 200, RetryDelay: time.Millisecond * 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	ws, topic := subscribe(t, realtime, scope)
	client := connectGRPC(t, identityPort{actor}, sendPort{service})
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()
	authenticated := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+capability)
	unauthenticated := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer invalid")
	_, err = client.SendMessage(unauthenticated, request(scope, body))
	expectCode(t, err, codes.Unauthenticated, contract.Unauthenticated)
	_, err = client.SendMessage(authenticated, request(foreign, body))
	expectCode(t, err, codes.NotFound, contract.NotFound)
	if authority.calls.Load() != 1 || sequence.Load() != 0 {
		t.Fatal("wrong credentials or foreign tenant reached send policy or generated a mutation candidate")
	}

	first, err := client.SendMessage(authenticated, request(scope, body))
	if err != nil {
		t.Fatal(err)
	}
	replay, err := client.SendMessage(authenticated, request(scope, body))
	if err != nil || first.GetMessageId().GetValue() == "" ||
		replay.GetMessageId().GetValue() != first.GetMessageId().GetValue() ||
		!slices.Equal(first.GetMilestones(), []pb.DeliveryMilestone{pb.DeliveryMilestone_DELIVERY_MILESTONE_ACCEPTED}) ||
		!slices.Equal(first.GetMilestones(), replay.GetMilestones()) {
		t.Fatalf("Volatile send replay did not preserve acceptance only: %v %v (%v)", first, replay, err)
	}
	_, err = client.SendMessage(authenticated, request(scope, body+" changed"))
	expectCode(t, err, codes.FailedPrecondition, contract.Conflict)
	authority.allow.Store(false)
	_, err = client.SendMessage(authenticated, request(scope, body))
	expectCode(t, err, codes.PermissionDenied, contract.Denied)
	if authority.calls.Load() != 5 {
		t.Fatalf("replay bypassed current authority: %d policy calls", authority.calls.Load())
	}

	immutableID, err := message.ParseID(first.GetMessageId().GetValue())
	if err != nil {
		t.Fatal(err)
	}
	entry, found, err := repo.Lookup(ctx, scope.Tenant(), immutableID)
	if err != nil || !found || entry.State != memory.Pending || entry.Envelope.Body() != body ||
		!entry.Envelope.AcceptedAt().Equal(now) {
		t.Fatalf("actual accepted outbox record = %+v %t %v", entry, found, err)
	}
	if stats, err := outbox.RunOnce(ctx); err != nil || stats != (dispatch.Stats{Claimed: 1, Acknowledged: 1}) {
		t.Fatalf("real dispatcher did not acknowledge one claim: %+v %v", stats, err)
	}
	wire := next(t, ws)
	if wire.Push == nil || wire.Push.Pub == nil || wire.Push.Channel != topic {
		t.Fatalf("expected real subscribed websocket publication: %+v", wire)
	}
	var payload struct {
		MessageID string    `json:"message_id"`
		Body      string    `json:"body"`
		Accepted  time.Time `json:"accepted_at"`
	}
	if err := json.Unmarshal(wire.Push.Pub.Data, &payload); err != nil ||
		payload.MessageID != immutableID.String() || payload.Body != body || !payload.Accepted.Equal(now) {
		t.Fatalf("actual WS publication differs from gRPC acceptance: %+v %v", payload, err)
	}
	if stats, err := outbox.RunOnce(ctx); err != nil || stats != (dispatch.Stats{}) {
		t.Fatalf("replay, conflict or deny queued extra claims: %+v, %v", stats, err)
	}
	entry, found, err = repo.Lookup(ctx, scope.Tenant(), immutableID)
	if err != nil || !found || entry.State != memory.Published || entry.Attempts != 1 {
		t.Fatalf("outbox did not settle one real attempt: %+v %t %v", entry, found, err)
	}
}

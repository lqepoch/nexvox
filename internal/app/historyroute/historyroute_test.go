package historyroute

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/lqepoch/nexvox/api/proto/nexvox/v1"
	"github.com/lqepoch/nexvox/internal/api/contract"
	grpcapi "github.com/lqepoch/nexvox/internal/api/grpc"
	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/history"
)

const fixtureBearer = "synthetic.local.history"
const fixtureBudget = 3 * time.Second

type restIdentity func(context.Context, string) (httpapi.Actor, error)
type grpcIdentity func(context.Context, string) (grpcapi.Actor, error)
type historyPolicy func(context.Context, history.Actor, channel.WorldChannelKey) error
type sendPolicy func(context.Context, send.VerifiedActor, channel.WorldChannelKey) error

func (f restIdentity) Authenticate(ctx context.Context, credential string) (httpapi.Actor, error) {
	return f(ctx, credential)
}
func (f grpcIdentity) Authenticate(ctx context.Context, credential string) (grpcapi.Actor, error) {
	return f(ctx, credential)
}
func (f historyPolicy) AuthorizeHistory(ctx context.Context, a history.Actor, route channel.WorldChannelKey) error {
	return f(ctx, a, route)
}
func (f sendPolicy) AuthorizeSend(ctx context.Context, a send.VerifiedActor, route channel.WorldChannelKey) error {
	return f(ctx, a, route)
}

type grpcSender struct{ service *send.Service }

func (r grpcSender) SendMessage(ctx context.Context, command grpcapi.SendCommand) (grpcapi.SendReceipt, error) {
	// Only convert DTOs. This always exercises the real send acceptance path.
	// 仅转换数据类型；始终运行真实发送接收路径。
	got, err := r.service.Send(ctx, send.VerifiedActor{Tenant: command.Actor.Tenant, Subject: command.Actor.Subject},
		send.Command{Route: command.Channel, IdempotencyKey: command.IdempotencyKey, Body: command.Body})
	if err != nil {
		return grpcapi.SendReceipt{}, grpcapi.Failure(contract.Unavailable)
	}
	return grpcapi.SendReceipt{ID: got.MessageID, Delivery: got.Delivery}, nil
}

func scope(t *testing.T, tenant, name string) channel.WorldChannelKey {
	t.Helper()
	a, aErr := channel.ParseTenantID(tenant)
	b, bErr := channel.ParseWorldID("world-a")
	c, cErr := channel.ParseChannelID(name)
	if err := errors.Join(aErr, bErr, cErr); err != nil {
		t.Fatal(err)
	}
	key, err := channel.NewWorldChannelKey(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func pbScope(route channel.WorldChannelKey) *pb.WorldChannel {
	return &pb.WorldChannel{TenantId: &pb.TenantId{Value: route.Tenant().String()},
		WorldId: &pb.WorldId{Value: route.World().String()}, ChannelId: &pb.ChannelId{Value: route.Channel().String()}}
}

func startGRPC(t *testing.T, name history.Actor, sender grpcapi.Sender, port grpcapi.Historian) (pb.MessageServiceClient, context.Context) {
	t.Helper()
	identity := grpcIdentity(func(_ context.Context, token string) (grpcapi.Actor, error) {
		if token != fixtureBearer {
			return grpcapi.Actor{}, grpcapi.Failure(contract.Unauthenticated)
		}
		return grpcapi.Actor{Tenant: name.Tenant, Subject: name.Subject}, nil
	})
	server, err := grpcapi.NewServer(identity, sender, port,
		grpcapi.Config{Timeout: time.Second, DefaultPageSize: 1, MaxPageSize: 8})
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
		case <-time.After(fixtureBudget):
			t.Error("fixture grpc listener did not stop")
		}
	})
	link, err := grpc.NewClient("passthrough:///local-history-test",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), fixtureBudget)
	t.Cleanup(func() { cancel(); _ = link.Close() })
	return pb.NewMessageServiceClient(link), metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+fixtureBearer)
}

func startREST(t *testing.T, name history.Actor, port httpapi.Historian) *httptest.Server {
	t.Helper()
	identity := restIdentity(func(_ context.Context, token string) (httpapi.Actor, error) {
		if token != fixtureBearer {
			return httpapi.Actor{}, httpapi.ErrUnauthenticated
		}
		return httpapi.Actor{Tenant: name.Tenant, Subject: name.Subject}, nil
	})
	handler, err := httpapi.NewHistoryHandler(identity, port, httpapi.HistoryConfig{
		Timeout: time.Second, DefaultPageSize: 1, MaxPageSize: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET "+httpapi.ListMessagesPath, handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

type restMessage struct {
	ID   string    `json:"messageId"`
	Body string    `json:"body"`
	At   time.Time `json:"acceptedAt"`
}

type restPage struct {
	Messages []restMessage `json:"messages"`
	Next     string        `json:"nextPageToken"`
}

func fetchREST(t *testing.T, server *httptest.Server, route channel.WorldChannelKey, bearerToken, cursor string) (int, []byte) {
	t.Helper()
	return fetchRESTWithSize(t, server, route, bearerToken, cursor, 1)
}

func fetchRESTWithSize(t *testing.T, server *httptest.Server, route channel.WorldChannelKey, bearerToken, cursor string, size uint32) (int, []byte) {
	t.Helper()
	path := fmt.Sprintf("%s/v1/tenants/%s/worlds/%s/channels/%s/messages?pageSize=%d",
		server.URL, route.Tenant().String(), route.World().String(), route.Channel().String(), size)
	if cursor != "" {
		path += "&pageToken=" + url.QueryEscape(cursor)
	}
	ctx, cancel := context.WithTimeout(t.Context(), fixtureBudget)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+bearerToken)
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.Header.Get("Cache-Control") != "private, no-store" {
		t.Fatal("history response did not protect privacy cache policy")
	}
	encoded, err := io.ReadAll(io.LimitReader(res.Body, 64*1024))
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, encoded
}

func decodeREST(t *testing.T, code int, body []byte) restPage {
	t.Helper()
	var page restPage
	if code != http.StatusOK || json.Unmarshal(body, &page) != nil {
		t.Fatalf("GET history = %d %s", code, body)
	}
	return page
}

func TestRealHistorySharesBoundedReplayAcrossRESTAndGRPC(t *testing.T) {
	target := scope(t, "tenant-a", "shared")
	private := scope(t, "tenant-a", "not-allowlisted")
	foreign := scope(t, "tenant-b", "shared")
	actor := history.Actor{Tenant: target.Tenant(), Subject: "verified-user"}
	start := time.Unix(1_800_000_000, 17).UTC()
	var clock atomic.Int64
	clock.Store(start.UnixNano())
	now := func() time.Time { return time.Unix(0, clock.Load()).UTC() }
	repo, err := memory.NewRepository(memory.Config{MaxRecords: 16, MaxAttempts: 2, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	var historyChecks, decision atomic.Int64
	authority := historyPolicy(func(ctx context.Context, who history.Actor, route channel.WorldChannelKey) error {
		historyChecks.Add(1)
		if _, ok := ctx.Deadline(); !ok || who != actor || route != target {
			t.Error("history authority received untrusted route or actor")
			return history.ErrNotFound
		}
		switch decision.Load() {
		case 1:
			return history.ErrNotFound
		case 2:
			return history.ErrDenied
		case 3:
			return errors.New("sensitive policy diagnostic")
		default:
			return nil
		}
	})
	adapters, err := New(repo, authority, Config{
		SharedRoutes: []channel.WorldChannelKey{target},
		History: history.Config{DefaultPageSize: 1, MaxPageSize: 8, Timeout: time.Second,
			CursorTTL: time.Minute, CursorKey: bytes.Repeat([]byte{0x62}, 32), Now: now},
	})
	if err != nil {
		t.Fatal(err)
	}
	appender, err := memory.NewSendAppender(repo)
	if err != nil {
		t.Fatal(err)
	}
	var sequence atomic.Int64
	actual, err := send.New(sendPolicy(func(_ context.Context, a send.VerifiedActor, route channel.WorldChannelKey) error {
		if a != (send.VerifiedActor{Tenant: actor.Tenant, Subject: actor.Subject}) || (route != target && route != private) {
			return send.ErrDenied
		}
		return nil
	}), appender, send.Config{Timeout: time.Second, Now: now,
		NewID: func(context.Context) (message.ID, error) {
			return message.ParseID(fmt.Sprintf("accepted-%d", sequence.Add(1)))
		}})
	if err != nil {
		t.Fatal(err)
	}
	rest := startREST(t, actor, adapters.REST())
	client, authenticated := startGRPC(t, actor, grpcSender{actual}, adapters.GRPC())

	sendAccepted := func(route channel.WorldChannelKey, key, messageBody string) string {
		t.Helper()
		reply, err := client.SendMessage(authenticated, &pb.SendMessageRequest{
			Channel: pbScope(route), IdempotencyKey: key, Body: messageBody,
		})
		if err != nil || reply.GetMessageId().GetValue() == "" ||
			!slices.Equal(reply.GetMilestones(), []pb.DeliveryMilestone{pb.DeliveryMilestone_DELIVERY_MILESTONE_ACCEPTED}) {
			t.Fatalf("real send did not accept in memory: %v %v", reply, err)
		}
		return reply.GetMessageId().GetValue()
	}
	oldest := sendAccepted(target, "key-old", "oldest")
	clock.Store(start.Add(time.Second).UnixNano())
	second := sendAccepted(target, "key-middle", "middle")
	firstAt := start.Add(2 * time.Second)
	clock.Store(firstAt.UnixNano())
	first := sendAccepted(target, "key-new", "newest")
	sendAccepted(private, "key-private", "unlisted bytes never visible")

	code, encoded := fetchREST(t, rest, target, fixtureBearer, "")
	p1 := decodeREST(t, code, encoded)
	if len(p1.Messages) != 1 || p1.Messages[0] != (restMessage{first, "newest", firstAt}) || p1.Next == "" {
		t.Fatalf("first REST page did not expose the real newest shared record: %+v", p1)
	}
	clock.Store(firstAt.Add(time.Second).UnixNano())
	newer := sendAccepted(target, "key-after-cursor", "outside initial window")
	replayQuery := &pb.ListMessagesRequest{Channel: pbScope(target), PageSize: 1, PageToken: p1.Next}
	// Both native v1 adapters share one authorization and cursor boundary.
	// 两种原生 v1 适配器共用同一授权与游标边界。
	var continuation string
	for range 2 {
		p2, err := client.ListMessages(authenticated, replayQuery)
		if err != nil || len(p2.GetMessages()) != 1 || p2.GetMessages()[0].GetMessageId().GetValue() != second ||
			p2.GetMessages()[0].GetBody() != "middle" || p2.GetNextPageToken() == "" {
			t.Fatalf("gRPC did not accept/replay the REST cursor: %v %v", p2, err)
		}
		continuation = p2.GetNextPageToken()
	}
	code, encoded = fetchREST(t, rest, target, fixtureBearer, continuation)
	last := decodeREST(t, code, encoded)
	if len(last.Messages) != 1 || last.Messages[0].ID != oldest || last.Next != "" {
		t.Fatalf("REST did not finish gRPC traversal: %+v", last)
	}
	code, encoded = fetchREST(t, rest, target, fixtureBearer, "")
	fresh := decodeREST(t, code, encoded)
	if len(fresh.Messages) != 1 || fresh.Messages[0].ID != newer {
		t.Fatalf("new initial page did not use fresh window: %+v", fresh)
	}

	const hidden = "{\"reason\":\"not_found\",\"retry\":\"no_retry\"}\n"
	beforeConceal := historyChecks.Load()
	for _, route := range []channel.WorldChannelKey{private, foreign} {
		code, encoded := fetchREST(t, rest, route, fixtureBearer, p1.Next)
		if code != 404 || string(encoded) != hidden {
			t.Fatalf("REST concealment leaked route or backend: %d %s", code, encoded)
		}
		_, err := client.ListMessages(authenticated, &pb.ListMessagesRequest{Channel: pbScope(route), PageSize: 1, PageToken: p1.Next})
		if st := status.Convert(err); st.Code() != codes.NotFound || st.Message() != "not_found" {
			t.Fatalf("gRPC concealment leaked route or backend: %v", err)
		}
	}
	if historyChecks.Load() != beforeConceal {
		t.Fatal("unlisted or foreign route reached the underlying authority")
	}

	code, encoded = fetchREST(t, rest, target, fixtureBearer, "valid-looking-invalid")
	if code != 400 || !strings.Contains(string(encoded), "invalid_request") {
		t.Fatalf("bad cursor REST result %d %s", code, encoded)
	}
	decision.Store(1)
	code, encoded = fetchREST(t, rest, target, fixtureBearer, p1.Next)
	if code != 404 || string(encoded) != hidden {
		t.Fatalf("revoked cursor exposed history: %d %s", code, encoded)
	}
	_, err = client.ListMessages(authenticated, replayQuery)
	if status.Code(err) != codes.NotFound {
		t.Fatalf("revoked gRPC cursor exposed history: %v", err)
	}
	decision.Store(2)
	code, _ = fetchREST(t, rest, target, fixtureBearer, p1.Next)
	if code != 403 {
		t.Fatalf("disclosable refusal mapped to %d", code)
	}
	decision.Store(3)
	code, encoded = fetchREST(t, rest, target, fixtureBearer, p1.Next)
	if code != 503 || strings.Contains(string(encoded), "sensitive") {
		t.Fatalf("authority failure used unsafe status or payload: %d %s", code, encoded)
	}
	_, err = client.ListMessages(authenticated, replayQuery)
	if st := status.Convert(err); st.Code() != codes.Unavailable || st.Message() != "unavailable" {
		t.Fatalf("unsafe gRPC failure mapping: %v", err)
	}
}

func TestCompositionFailsClosedWithoutExplicitPolicyOrKey(t *testing.T) {
	if value, err := New(nil, nil, Config{}); value != nil || !errors.Is(err, ErrConfig) {
		t.Fatal("unconfigured constructor was accepted")
	}
	repo, err := memory.NewRepository(memory.Config{MaxRecords: 1, MaxAttempts: 1, Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	allow := historyPolicy(func(context.Context, history.Actor, channel.WorldChannelKey) error { return nil })
	if value, err := New(repo, allow, Config{}); value != nil || !errors.Is(err, ErrConfig) {
		t.Fatal("unscoped shared route was accepted")
	}
	cfg := Config{SharedRoutes: []channel.WorldChannelKey{scope(t, "tenant", "general")},
		History: history.Config{DefaultPageSize: 1, MaxPageSize: 1, Timeout: time.Second, CursorTTL: time.Minute, Now: time.Now}}
	if value, err := New(repo, allow, cfg); value != nil || !errors.Is(err, ErrConfig) {
		t.Fatal("unconfigured cursor key was accepted")
	}
	var absent *Adapters
	if _, err := absent.REST().ListMessages(t.Context(), httpapi.HistoryQuery{}); !errors.Is(err, httpapi.ErrUnavailable) {
		t.Fatal("nil REST wiring did not fail closed")
	}
	if _, err := absent.GRPC().ListMessages(t.Context(), grpcapi.HistoryQuery{}); err != grpcapi.Failure(contract.Unavailable) {
		t.Fatal("nil gRPC wiring did not fail closed")
	}
}

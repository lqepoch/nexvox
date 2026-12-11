package grpcapi

import (
	"context"
	"errors"
	"fmt"
	"net"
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
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type authFunc func(context.Context, string) (Actor, error)
type sendFunc func(context.Context, SendCommand) (SendReceipt, error)
type historyFunc func(context.Context, HistoryQuery) (HistoryPage, error)

func (f authFunc) Authenticate(ctx context.Context, raw string) (Actor, error) { return f(ctx, raw) }
func (f sendFunc) SendMessage(ctx context.Context, command SendCommand) (SendReceipt, error) {
	return f(ctx, command)
}
func (f historyFunc) ListMessages(ctx context.Context, query HistoryQuery) (HistoryPage, error) {
	return f(ctx, query)
}

const fixtureBearer = "Bearer synthetic.grpc.token"

func tenantFixture(t *testing.T) Actor {
	t.Helper()
	id, err := channel.ParseTenantID("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	return Actor{Tenant: id, Subject: "verified-user"}
}

func routeFixture(tenant string) *pb.WorldChannel {
	return &pb.WorldChannel{TenantId: &pb.TenantId{Value: tenant}, WorldId: &pb.WorldId{Value: "world-a"},
		ChannelId: &pb.ChannelId{Value: "general"}}
}

func testConfig() Config {
	return Config{Timeout: time.Second, DefaultPageSize: 20, MaxPageSize: 100}
}

func testClient(t *testing.T, auth Authenticator, send Sender, history Historian, cfg Config) pb.MessageServiceClient {
	t.Helper()
	server, err := NewServer(auth, send, history, cfg)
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
		case <-time.After(time.Second):
			t.Error("local gRPC server did not stop")
		}
	})

	// This insecure credential is exclusively for the in-memory test dialer.
	// 不加密的传输凭据仅用于内存测试拨号器。
	conn, err := grpc.NewClient("passthrough:///grpcapi-fixture",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewMessageServiceClient(conn)
}

func metadataContext(t *testing.T, authorization ...string) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	t.Cleanup(cancel)
	md := metadata.MD{}
	for _, value := range authorization {
		md.Append("authorization", value)
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func checkStatus(t *testing.T, err error, code codes.Code, expected contract.Reason) {
	t.Helper()
	if got := status.Convert(err); got.Code() != code || got.Message() != string(expected) {
		t.Fatalf("status = (%s, %q), want (%s, %q)", got.Code(), got.Message(), code, expected)
	}
}

func forbidSend(t *testing.T) Sender {
	t.Helper()
	return sendFunc(func(context.Context, SendCommand) (SendReceipt, error) {
		t.Error("rejected request reached the write port")
		return SendReceipt{}, errors.New("should not be called")
	})
}

func forbidHistory(t *testing.T) Historian {
	t.Helper()
	return historyFunc(func(context.Context, HistoryQuery) (HistoryPage, error) {
		t.Error("rejected request reached the history port")
		return HistoryPage{}, errors.New("should not be called")
	})
}

func TestSendUsesTrustedActorAndWitnessedMilestones(t *testing.T) {
	who := tenantFixture(t)
	id, err := message.ParseID("receipt-1")
	if err != nil {
		t.Fatal(err)
	}
	witnessed, err := message.StartDelivery(true).Record(message.Persisted)
	if err != nil {
		t.Fatal(err)
	}
	auth := authFunc(func(ctx context.Context, raw string) (Actor, error) {
		if _, ok := ctx.Deadline(); !ok || raw != "synthetic.grpc.token" {
			t.Error("incorrect auth credential or deadline")
		}
		return who, nil
	})
	sender := sendFunc(func(ctx context.Context, command SendCommand) (SendReceipt, error) {
		if _, ok := ctx.Deadline(); !ok || command.Actor != who ||
			command.Channel.Tenant() != who.Tenant || command.Channel.World().String() != "world-a" ||
			command.Channel.Channel().String() != "general" || command.Body != "你好 😀\n" ||
			command.IdempotencyKey != "key-1" {
			t.Errorf("write port received unexpected inputs: %+v", command)
		}
		return SendReceipt{ID: id, Delivery: witnessed}, nil
	})
	client := testClient(t, auth, sender, forbidHistory(t), testConfig())
	got, err := client.SendMessage(metadataContext(t, "bEaReR synthetic.grpc.token"),
		&pb.SendMessageRequest{Channel: routeFixture("tenant-a"), Body: "你好 😀\n", IdempotencyKey: "key-1"})
	if err != nil || got.GetMessageId().GetValue() != "receipt-1" ||
		!slices.Equal(got.GetMilestones(), []pb.DeliveryMilestone{
			pb.DeliveryMilestone_DELIVERY_MILESTONE_ACCEPTED, pb.DeliveryMilestone_DELIVERY_MILESTONE_PERSISTED,
		}) {
		t.Fatalf("send receipt = %v, %v", got, err)
	}
}

func TestSendRejectsBeforeWrite(t *testing.T) {
	who := tenantFixture(t)
	for _, tc := range []struct {
		name  string
		auth  []string
		route *pb.WorldChannel
		key   string
		body  string
		code  codes.Code
		want  contract.Reason
	}{
		{"no bearer", nil, routeFixture("tenant-a"), "key", "body", codes.Unauthenticated, contract.Unauthenticated},
		{"duplicate bearer", []string{fixtureBearer, fixtureBearer}, routeFixture("tenant-a"), "key", "body", codes.Unauthenticated, contract.Unauthenticated},
		{"bad bearer scheme", []string{"Basic token"}, routeFixture("tenant-a"), "key", "body", codes.Unauthenticated, contract.Unauthenticated},
		{"joined bearer", []string{fixtureBearer + ",Bearer b"}, routeFixture("tenant-a"), "key", "body", codes.Unauthenticated, contract.Unauthenticated},
		{"empty bearer", []string{"Bearer ==="}, routeFixture("tenant-a"), "key", "body", codes.Unauthenticated, contract.Unauthenticated},
		{"unverified bearer", []string{"Bearer unverified"}, routeFixture("tenant-a"), "key", "body", codes.Unauthenticated, contract.Unauthenticated},
		{"cross tenant", []string{fixtureBearer}, routeFixture("tenant-b"), "key", "body", codes.NotFound, contract.NotFound},
		{"missing route", []string{fixtureBearer}, nil, "key", "body", codes.InvalidArgument, contract.Invalid},
		{"malformed route", []string{fixtureBearer}, routeFixture("tenant.a"), "key", "body", codes.InvalidArgument, contract.Invalid},
		{"missing key", []string{fixtureBearer}, routeFixture("tenant-a"), "", "body", codes.InvalidArgument, contract.Invalid},
		{"invalid key", []string{fixtureBearer}, routeFixture("tenant-a"), "key.1", "body", codes.InvalidArgument, contract.Invalid},
		{"raw body over app limit", []string{fixtureBearer}, routeFixture("tenant-a"), "key", strings.Repeat("x", maxBodyBytes+1), codes.InvalidArgument, contract.Invalid},
		{"escaped body over app limit", []string{fixtureBearer}, routeFixture("tenant-a"), "key", strings.Repeat("<", maxEncodedBody/6+1), codes.InvalidArgument, contract.Invalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := testClient(t, authFunc(func(_ context.Context, raw string) (Actor, error) {
				if raw != "synthetic.grpc.token" {
					return Actor{}, fmt.Errorf("private: %w", Failure(contract.Unauthenticated))
				}
				return who, nil
			}), forbidSend(t), forbidHistory(t), testConfig())
			_, err := client.SendMessage(metadataContext(t, tc.auth...), &pb.SendMessageRequest{
				Channel: tc.route, IdempotencyKey: tc.key, Body: tc.body,
			})
			checkStatus(t, err, tc.code, tc.want)
		})
	}
}

func TestGRPCMessageSizeBlocksBeforeAuth(t *testing.T) {
	client := testClient(t, authFunc(func(context.Context, string) (Actor, error) {
		t.Error("oversized binary request reached authentication")
		return Actor{}, nil
	}), forbidSend(t), forbidHistory(t), testConfig())
	_, err := client.SendMessage(metadataContext(t, fixtureBearer), &pb.SendMessageRequest{
		Channel: routeFixture("tenant-a"), IdempotencyKey: "key", Body: strings.Repeat("x", maxReceiveBytes),
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("wire cap result = %v", err)
	}
}

func TestSafeApplicationStatusAndMissingReceipt(t *testing.T) {
	who := tenantFixture(t)
	for _, tc := range []struct {
		input error
		code  codes.Code
		want  contract.Reason
	}{
		{nil, codes.Internal, contract.Internal},
		{errors.New("server-only path"), codes.Internal, contract.Internal},
		{status.Error(codes.PermissionDenied, "untrusted backend grpc error"), codes.Internal, contract.Internal},
		{Failure("private failure name"), codes.Internal, contract.Internal},
		{Failure(contract.Invalid), codes.InvalidArgument, contract.Invalid},
		{Failure(contract.Unauthenticated), codes.Unauthenticated, contract.Unauthenticated},
		{Failure(contract.NotFound), codes.NotFound, contract.NotFound},
		{Failure(contract.Denied), codes.PermissionDenied, contract.Denied},
		{Failure(contract.Conflict), codes.FailedPrecondition, contract.Conflict},
		{Failure(contract.ResourceExhausted), codes.ResourceExhausted, contract.ResourceExhausted},
		{Failure(contract.Unavailable), codes.Unavailable, contract.Unavailable},
		{context.DeadlineExceeded, codes.Unavailable, contract.Unavailable},
	} {
		t.Run(string(tc.want), func(t *testing.T) {
			client := testClient(t, authFunc(func(context.Context, string) (Actor, error) { return who, nil }),
				sendFunc(func(context.Context, SendCommand) (SendReceipt, error) {
					if tc.input == nil {
						return SendReceipt{}, nil
					}
					return SendReceipt{}, fmt.Errorf("private detail: %w", tc.input)
				}), forbidHistory(t), testConfig())
			_, err := client.SendMessage(metadataContext(t, fixtureBearer), &pb.SendMessageRequest{
				Channel: routeFixture("tenant-a"), IdempotencyKey: "key", Body: "body",
			})
			checkStatus(t, err, tc.code, tc.want)
		})
	}
}

func TestHistoryReauthorizesEachOpaquePage(t *testing.T) {
	who := tenantFixture(t)
	id, err := message.ParseID("message-1")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(42, 7).UTC()
	entry, err := message.NewEnvelope(id, "body", at)
	if err != nil {
		t.Fatal(err)
	}
	var checks atomic.Int32
	client := testClient(t, authFunc(func(context.Context, string) (Actor, error) { return who, nil }),
		forbidSend(t), historyFunc(func(ctx context.Context, q HistoryQuery) (HistoryPage, error) {
			if _, ok := ctx.Deadline(); !ok || q.Actor != who || q.Channel.Tenant() != who.Tenant || q.PageSize != 20 {
				t.Errorf("history port received unbound or unbounded query: %+v", q)
			}
			switch checks.Add(1) {
			case 1:
				if q.PageToken != "" {
					t.Error("first page unexpectedly has a cursor")
				}
				return HistoryPage{Messages: []message.Envelope{entry}, NextPageToken: "opaque.page-2"}, nil
			case 2:
				if q.PageToken != "opaque.page-2" {
					t.Error("second page cursor was rewritten")
				}
				return HistoryPage{}, nil
			default:
				return HistoryPage{}, Failure(contract.NotFound)
			}
		}), testConfig())
	ctx := metadataContext(t, fixtureBearer)
	first, err := client.ListMessages(ctx, &pb.ListMessagesRequest{Channel: routeFixture("tenant-a")})
	if err != nil || first.GetNextPageToken() != "opaque.page-2" || len(first.GetMessages()) != 1 ||
		first.GetMessages()[0].GetMessageId().GetValue() != "message-1" ||
		first.GetMessages()[0].GetBody() != "body" || !first.GetMessages()[0].GetAcceptedAt().AsTime().Equal(at) {
		t.Fatalf("first history: %v, %v", first, err)
	}
	next := &pb.ListMessagesRequest{Channel: routeFixture("tenant-a"), PageSize: 20, PageToken: first.GetNextPageToken()}
	second, err := client.ListMessages(ctx, next)
	if err != nil || len(second.GetMessages()) != 0 || second.GetNextPageToken() != "" {
		t.Fatalf("last history: %v, %v", second, err)
	}
	_, err = client.ListMessages(ctx, next)
	checkStatus(t, err, codes.NotFound, contract.NotFound)
}

func TestHistoryRejectsUnboundRouteOrMalformedPagination(t *testing.T) {
	who := tenantFixture(t)
	client := testClient(t, authFunc(func(context.Context, string) (Actor, error) { return who, nil }),
		forbidSend(t), forbidHistory(t), testConfig())
	for _, tc := range []struct {
		tenant string
		size   uint32
		token  string
		code   codes.Code
		want   contract.Reason
	}{
		{"tenant-b", 200, "invalid/cursor", codes.NotFound, contract.NotFound},
		{"tenant-a", 101, "", codes.InvalidArgument, contract.Invalid},
		{"tenant-a", 20, "invalid/cursor", codes.InvalidArgument, contract.Invalid},
		{"tenant-a", 20, strings.Repeat("x", maxCursorBytes+1), codes.InvalidArgument, contract.Invalid},
	} {
		_, err := client.ListMessages(metadataContext(t, fixtureBearer), &pb.ListMessagesRequest{
			Channel: routeFixture(tc.tenant), PageSize: tc.size, PageToken: tc.token,
		})
		checkStatus(t, err, tc.code, tc.want)
	}
}

func TestHistoryRejectsInvalidApplicationPagesAndUnavailableAuthority(t *testing.T) {
	who := tenantFixture(t)
	cfg := testConfig()
	cfg.Timeout = 25 * time.Millisecond
	for _, tc := range []struct {
		name    string
		auth    Authenticator
		history Historian
		code    codes.Code
		want    contract.Reason
	}{
		{"auth rejects late valid actor", authFunc(func(ctx context.Context, _ string) (Actor, error) {
			<-ctx.Done()
			return who, nil
		}), forbidHistory(t), codes.Unavailable, contract.Unavailable},
		{"authority outage", authFunc(func(context.Context, string) (Actor, error) {
			return Actor{}, errors.New("private backend unavailable")
		}), forbidHistory(t), codes.Unavailable, contract.Unavailable},
		{"late history shouldn't escape", nil, historyFunc(func(ctx context.Context, _ HistoryQuery) (HistoryPage, error) {
			<-ctx.Done()
			return HistoryPage{NextPageToken: "should-not-expose"}, nil
		}), codes.Unavailable, contract.Unavailable},
		{"bad history cursor", nil, historyFunc(func(context.Context, HistoryQuery) (HistoryPage, error) {
			return HistoryPage{NextPageToken: "bad/token"}, nil
		}), codes.Internal, contract.Internal},
		{"history cursor does not advance", nil, historyFunc(func(context.Context, HistoryQuery) (HistoryPage, error) {
			return HistoryPage{NextPageToken: "prior"}, nil
		}), codes.Internal, contract.Internal},
		{"empty message value", nil, historyFunc(func(context.Context, HistoryQuery) (HistoryPage, error) {
			return HistoryPage{Messages: []message.Envelope{{}}}, nil
		}), codes.Internal, contract.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auth := tc.auth
			if auth == nil {
				auth = authFunc(func(context.Context, string) (Actor, error) { return who, nil })
			}
			limit := cfg
			if !strings.Contains(tc.name, "late") {
				limit.Timeout = time.Second
			}
			client := testClient(t, auth, forbidSend(t), tc.history, limit)
			_, err := client.ListMessages(metadataContext(t, fixtureBearer), &pb.ListMessagesRequest{
				Channel: routeFixture("tenant-a"), PageToken: "prior",
			})
			checkStatus(t, err, tc.code, tc.want)
		})
	}
	if server, err := NewServer(nil, nil, nil, Config{}); server != nil || err == nil {
		t.Fatal("invalid config created a registered service")
	}
}

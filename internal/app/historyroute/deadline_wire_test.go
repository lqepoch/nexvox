package historyroute

import (
	"context"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/lqepoch/nexvox/api/proto/nexvox/v1"
	"github.com/lqepoch/nexvox/internal/api/contract"
	grpcapi "github.com/lqepoch/nexvox/internal/api/grpc"
	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type deadlineWireREST func(context.Context, httpapi.HistoryQuery) (httpapi.HistoryPage, error)

func (f deadlineWireREST) ListMessages(ctx context.Context, q httpapi.HistoryQuery) (httpapi.HistoryPage, error) {
	return f(ctx, q)
}

type deadlineWireGRPC func(context.Context, grpcapi.HistoryQuery) (grpcapi.HistoryPage, error)

func (f deadlineWireGRPC) ListMessages(ctx context.Context, q grpcapi.HistoryQuery) (grpcapi.HistoryPage, error) {
	return f(ctx, q)
}

func TestLoopbackHistoryDeadlineNeverReturnsLateBody(t *testing.T) {
	route := scope(t, "tenant-deadline", "shared")
	known := history.Actor{Tenant: route.Tenant(), Subject: "verified-history-member"}
	id, err := message.ParseID("late-id")
	if err != nil {
		t.Fatal(err)
	}
	row, err := message.NewEnvelope(id, "synthetic late private body", time.Unix(1800000000, 17).UTC())
	if err != nil {
		t.Fatal(err)
	}
	const lateCursor = "synthetic-late-cursor"
	var lateREST, lateGRPC atomic.Int32
	observeDeadline := func(ctx context.Context, target channel.WorldChannelKey, tenant channel.TenantID, subject string, pageSize uint32, pageToken string, seen *atomic.Int32) bool {
		if target != route || tenant != known.Tenant || subject != known.Subject || pageSize != 1 || pageToken != "" {
			return false
		}
		if _, bounded := ctx.Deadline(); !bounded {
			return false
		}
		<-ctx.Done()
		if ctx.Err() != context.DeadlineExceeded {
			return false
		}
		seen.Add(1)
		return true
	}
	// Fault injection: return a valid page only once the server-owned deadline
	// fires. The transport must suppress both its body and its cursor.
	// 故障注入：服务端期限触发后才返回格式有效的分页；传输层必须隐藏正文及游标。
	rest := startREST(t, known, deadlineWireREST(func(ctx context.Context, q httpapi.HistoryQuery) (httpapi.HistoryPage, error) {
		if !observeDeadline(ctx, q.Channel, q.Actor.Tenant, q.Actor.Subject, q.PageSize, q.PageToken, &lateREST) {
			return httpapi.HistoryPage{}, httpapi.ErrUnavailable
		}
		return httpapi.HistoryPage{Messages: []message.Envelope{row}, NextPageToken: lateCursor}, nil
	}))
	if bind, ok := rest.Listener.Addr().(*net.TCPAddr); !ok || !bind.IP.IsLoopback() || bind.Port == 0 {
		t.Fatal("REST fixture is not on owned ephemeral loopback")
	}
	code, encoded := fetchREST(t, rest, route, fixtureBearer, "")
	if lateREST.Load() != 1 || code != http.StatusServiceUnavailable || string(encoded) != "{\"reason\":\"unavailable\",\"retry\":\"retry_with_backoff\"}\n" {
		t.Fatalf("REST late page was not replaced with the canonical failure: code=%d, deadline observations=%d", code, lateREST.Load())
	}

	native, ctx := loopbackDurableGRPC(t, known, deadlineWireGRPC(func(ctx context.Context, q grpcapi.HistoryQuery) (grpcapi.HistoryPage, error) {
		if !observeDeadline(ctx, q.Channel, q.Actor.Tenant, q.Actor.Subject, q.PageSize, q.PageToken, &lateGRPC) {
			return grpcapi.HistoryPage{}, grpcapi.Failure(contract.Unavailable)
		}
		return grpcapi.HistoryPage{Messages: []message.Envelope{row}, NextPageToken: lateCursor}, nil
	}))
	reply, err := native.ListMessages(ctx, &pb.ListMessagesRequest{Channel: pbScope(route), PageSize: 1})
	failure := status.Convert(err)
	// REST advertises retry advice. The existing gRPC wire deliberately sends
	// a canonical reason and no details; absence of a retry hint is not parity drift.
	// REST 会返回重试建议；现有 gRPC 只返回规范原因，不附加重试详情。
	if lateGRPC.Load() != 1 || reply != nil || failure.Code() != codes.Unavailable || failure.Message() != "unavailable" ||
		len(failure.Details()) != 0 || ctx.Err() != nil {
		t.Fatalf("gRPC late page was not replaced with the canonical failure: status=%s, deadline observations=%d",
			failure.Code(), lateGRPC.Load())
	}
}

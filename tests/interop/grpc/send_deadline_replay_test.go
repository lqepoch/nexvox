package grpcinterop_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/lqepoch/nexvox/api/proto/nexvox/v1"
	"github.com/lqepoch/nexvox/internal/api/contract"
	grpcapi "github.com/lqepoch/nexvox/internal/api/grpc"
	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/authorization"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
)

type lateSendGRPC func(context.Context, grpcapi.SendCommand) (grpcapi.SendReceipt, error)

func (f lateSendGRPC) SendMessage(ctx context.Context, c grpcapi.SendCommand) (grpcapi.SendReceipt, error) {
	return f(ctx, c)
}

type lateSendREST func(context.Context, httpapi.SendCommand) (httpapi.SendReceipt, error)

func (f lateSendREST) SendMessage(ctx context.Context, c httpapi.SendCommand) (httpapi.SendReceipt, error) {
	return f(ctx, c)
}

type lateAuthREST func(context.Context, string) (httpapi.Actor, error)

func (f lateAuthREST) Authenticate(ctx context.Context, raw string) (httpapi.Actor, error) {
	return f(ctx, raw)
}

func TestLateSendReceiptIsSuppressedAndCanonicalRetryRecovers(t *testing.T) {
	for _, lateTransport := range []string{"REST", "gRPC"} {
		t.Run(lateTransport, func(t *testing.T) {
			route := makeScope(t, "tenant-a")
			actor := send.VerifiedActor{Tenant: route.Tenant(), Subject: "fixture-user"}
			repo, err := memory.NewRepository(memory.Config{MaxRecords: 8, MaxAttempts: 2, Now: time.Now})
			if err != nil {
				t.Fatal(err)
			}
			appender, err := memory.NewSendAppender(repo)
			if err != nil {
				t.Fatal(err)
			}
			authority := &fixtureAuthority{actor: actor, route: route}
			authority.allow.Store(true)
			gate, err := authorization.New(authority, 250*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			var ids atomic.Int64
			service, err := send.New(policyPort{gate}, appender, send.Config{Timeout: time.Second, Now: time.Now,
				NewID: func(context.Context) (message.ID, error) {
					return message.ParseID(fmt.Sprintf("candidate-%d", ids.Add(1)))
				}})
			if err != nil {
				t.Fatal(err)
			}
			var late, senderEntries atomic.Int32
			delay := func(ctx context.Context, id message.ID) {
				if id.String() != "candidate-1" {
					return
				}
				<-ctx.Done()
				if ctx.Err() == context.DeadlineExceeded {
					late.Add(1)
				}
			}
			rest, err := httpapi.NewSendHandler(lateAuthREST(func(ctx context.Context, raw string) (httpapi.Actor, error) {
				got, err := (identityPort{actor}).Authenticate(ctx, raw)
				if err != nil {
					return httpapi.Actor{}, httpapi.ErrUnauthenticated
				}
				return httpapi.Actor{Tenant: got.Tenant, Subject: got.Subject}, nil
			}), lateSendREST(func(ctx context.Context, c httpapi.SendCommand) (httpapi.SendReceipt, error) {
				senderEntries.Add(1)
				got, err := service.Send(ctx, send.VerifiedActor{Tenant: c.Actor.Tenant, Subject: c.Actor.Subject}, send.Command{
					Route: c.Channel, IdempotencyKey: c.IdempotencyKey, Body: c.Body,
				})
				if err != nil {
					if errors.Is(err, send.ErrConflict) {
						return httpapi.SendReceipt{}, httpapi.ErrConflict
					}
					return httpapi.SendReceipt{}, httpapi.ErrUnavailable
				}
				if lateTransport == "REST" && ids.Load() == 1 {
					delay(ctx, got.MessageID)
				}
				return httpapi.SendReceipt{ID: got.MessageID, Delivery: got.Delivery}, nil
			}), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			mux.Handle("POST "+httpapi.SendMessagePath, rest)
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)
			native := connectGRPC(t, identityPort{actor}, lateSendGRPC(func(ctx context.Context, c grpcapi.SendCommand) (grpcapi.SendReceipt, error) {
				senderEntries.Add(1)
				got, err := (sendPort{service}).SendMessage(ctx, c)
				if err == nil && lateTransport == "gRPC" && ids.Load() == 1 {
					delay(ctx, got.ID)
				}
				return got, err
			}))
			restPost := func(body string) (int, []byte) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), budget)
				defer cancel()
				path := "/v1/tenants/tenant-a/worlds/world-a/channels/general/messages"
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+path, strings.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+capability)
				req.Header.Set("Idempotency-Key", key)
				req.Header.Set("Content-Type", "application/json")
				resp, err := server.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				raw, err := io.ReadAll(io.LimitReader(resp.Body, 1024))
				if err != nil || resp.Header.Get("Cache-Control") != "private, no-store" {
					t.Fatalf("invalid REST response: %v", err)
				}
				return resp.StatusCode, raw
			}
			nativePost := func(body string) (*pb.SendMessageResponse, error) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), budget)
				defer cancel()
				return native.SendMessage(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+capability), request(route, body))
			}
			const escaped = `{"body":"caf\u00e9"}`
			const composed = "café"
			if lateTransport == "REST" {
				code, raw := restPost(escaped)
				if code != http.StatusServiceUnavailable || string(raw) != "{\"reason\":\"unavailable\",\"retry\":\"retry_with_backoff\"}\n" {
					t.Fatalf("late REST acceptance exposed: status=%d body=%q", code, raw)
				}
				result, err := nativePost(composed)
				if err != nil || result.GetMessageId().GetValue() != "candidate-1" ||
					!slices.Equal(result.GetMilestones(), []pb.DeliveryMilestone{pb.DeliveryMilestone_DELIVERY_MILESTONE_ACCEPTED}) {
					t.Fatalf("gRPC did not recover original exact acceptance: %v %v", result, err)
				}
			} else {
				result, err := nativePost(composed)
				expectCode(t, err, codes.Unavailable, contract.Unavailable)
				if result != nil {
					t.Fatal("late gRPC acceptance exposed")
				}
				code, raw := restPost(escaped)
				var reply struct {
					ID         string   `json:"messageId"`
					Milestones []string `json:"milestones"`
				}
				if code != http.StatusAccepted || json.Unmarshal(raw, &reply) != nil || reply.ID != "candidate-1" ||
					!slices.Equal(reply.Milestones, []string{"DELIVERY_MILESTONE_ACCEPTED"}) {
					t.Fatalf("REST did not recover original exact acceptance: %d %q", code, raw)
				}
			}
			// Two encodings above represent the same body; decomposed Unicode does not
			// silently normalize into it. Then inspect currently claimable local work only.
			// 上述两种编码代表相同正文；分解形式的 Unicode 不会被自动归一化。随后仅检查当前可认领的本地工作。
			_, err = nativePost("cafe\u0301")
			expectCode(t, err, codes.FailedPrecondition, contract.Conflict)
			if n := senderEntries.Load(); n != 3 {
				t.Fatalf("expected one sender entry for each of three explicit requests; got %d", n)
			}
			claims, err := repo.ClaimDue(t.Context(), route.Tenant(), "verify", 8, time.Second)
			if late.Load() != 1 || err != nil || len(claims) != 1 || claims[0].Entry.Envelope.ID().String() != "candidate-1" ||
				claims[0].Entry.Envelope.Body() != composed {
				t.Fatalf("did not witness one late valid receipt and one currently claimable matching local job: deadline=%d jobs=%d err=%v", late.Load(), len(claims), err)
			}
		})
	}
}

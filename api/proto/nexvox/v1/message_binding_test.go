package nexvoxv1

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestGeneratedDescriptor(t *testing.T) {
	pbService := File_nexvox_v1_message_proto.Services().ByName("MessageService")
	if pbService == nil || pbService.FullName() != "nexvox.v1.MessageService" || pbService.Methods().Len() != 2 {
		t.Fatal("invalid reflected MessageService")
	}
	if MessageService_ServiceDesc.ServiceName != string(pbService.FullName()) ||
		len(MessageService_ServiceDesc.Methods) != 2 || len(MessageService_ServiceDesc.Streams) != 0 {
		t.Fatal("grpc and protobuf service descriptors disagree")
	}
	for i, name := range []string{"SendMessage", "ListMessages"} {
		method := pbService.Methods().Get(i)
		if string(method.Name()) != name || string(method.Input().FullName()) != "nexvox.v1."+name+"Request" ||
			string(method.Output().FullName()) != "nexvox.v1."+name+"Response" ||
			method.IsStreamingClient() || method.IsStreamingServer() ||
			MessageService_ServiceDesc.Methods[i].MethodName != name {
			t.Fatalf("invalid reflected unary method %s", name)
		}
	}
	if MessageService_SendMessage_FullMethodName != "/nexvox.v1.MessageService/SendMessage" ||
		MessageService_ListMessages_FullMethodName != "/nexvox.v1.MessageService/ListMessages" {
		t.Fatal("unqualified generated method paths")
	}
}

func TestGoldenWireRoundTrips(t *testing.T) {
	file, err := os.Open("../../testdata/v1_wire.hex")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	request := &SendMessageRequest{}
	list := &ListMessagesRequest{}
	response := &SendMessageResponse{}
	messages := map[string]proto.Message{"send_message": request, "list_messages": list, "send_result": response}
	seen := make(map[string]bool, len(messages))
	scan := bufio.NewScanner(file)
	for scan.Scan() {
		fixture, body, ok := strings.Cut(scan.Text(), " ")
		value, listed := messages[fixture]
		if !ok || !listed || seen[fixture] {
			t.Fatalf("unexpected wire fixture name: %q", fixture)
		}
		seen[fixture] = true
		raw, err := hex.DecodeString(body)
		if err != nil {
			t.Fatalf("decode fixture %s: %v", fixture, err)
		}
		if err := proto.Unmarshal(raw, value); err != nil {
			t.Fatalf("decode generated %s: %v", fixture, err)
		}
		got, err := (proto.MarshalOptions{Deterministic: true}).Marshal(value)
		if err != nil || !bytes.Equal(got, raw) {
			t.Fatalf("golden %s changed wire: %x, %v", fixture, got, err)
		}
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	if len(seen) != len(messages) ||
		request.GetChannel().GetTenantId().GetValue() != "synthetic-tenant" ||
		request.GetChannel().GetWorldId().GetValue() != "synthetic-world" ||
		request.GetChannel().GetChannelId().GetValue() != "synthetic-channel" ||
		request.GetIdempotencyKey() != "send-fixture-01" ||
		list.GetPageSize() != 20 || list.GetPageToken() != "opaque-fixture" ||
		response.GetMessageId().GetValue() != "message-fixture-01" || len(response.GetMilestones()) != 1 ||
		response.GetMilestones()[0] != DeliveryMilestone_DELIVERY_MILESTONE_ACCEPTED {
		t.Fatal("decoded golden wire does not match the v1 domain fixture")
	}
}

type testMessageServer struct {
	UnimplementedMessageServiceServer
}

func (testMessageServer) SendMessage(_ context.Context, req *SendMessageRequest) (*SendMessageResponse, error) {
	if req.GetChannel().GetTenantId().GetValue() != "fixture-tenant" ||
		req.GetIdempotencyKey() != "fixture-key" || req.GetBody() != "synthetic body" {
		return nil, status.Error(codes.InvalidArgument, "invalid fixture")
	}
	return &SendMessageResponse{MessageId: &MessageId{Value: "fixture-message"}, Milestones: []DeliveryMilestone{
		DeliveryMilestone_DELIVERY_MILESTONE_ACCEPTED,
	}}, nil
}

func (testMessageServer) ListMessages(_ context.Context, req *ListMessagesRequest) (*ListMessagesResponse, error) {
	if req.GetPageToken() != "fixture-cursor" {
		return nil, status.Error(codes.InvalidArgument, "invalid fixture cursor")
	}
	return &ListMessagesResponse{Messages: []*Message{{
		MessageId: &MessageId{Value: "fixture-message"}, Body: "synthetic body",
		AcceptedAt: timestamppb.New(time.Unix(42, 7).UTC()),
	}}}, nil
}

func TestGeneratedGRPCRoundTrip(t *testing.T) {
	// Only an in-memory listener is used; this does not start an HTTP or production gRPC service.
	// 仅使用内存监听器；不会启动 HTTP 服务或生产 gRPC 服务。
	listener := bufconn.Listen(64 * 1024)
	done := make(chan error, 1)
	server := grpc.NewServer()
	RegisterMessageServiceServer(server, testMessageServer{})
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		listener.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("in-memory gRPC test server did not stop")
		}
	})
	conn, err := grpc.NewClient("passthrough:///nexvox-grpc-test",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	client := NewMessageServiceClient(conn)
	scope := &WorldChannel{TenantId: &TenantId{Value: "fixture-tenant"}, WorldId: &WorldId{Value: "world"},
		ChannelId: &ChannelId{Value: "channel"}}
	receipt, err := client.SendMessage(ctx, &SendMessageRequest{Channel: scope, Body: "synthetic body", IdempotencyKey: "fixture-key"})
	if err != nil || receipt.GetMessageId().GetValue() != "fixture-message" || len(receipt.GetMilestones()) != 1 ||
		receipt.GetMilestones()[0] != DeliveryMilestone_DELIVERY_MILESTONE_ACCEPTED {
		t.Fatalf("generated send receipt = %v, %v", receipt, err)
	}
	page, err := client.ListMessages(ctx, &ListMessagesRequest{Channel: scope, PageSize: 20, PageToken: "fixture-cursor"})
	if err != nil || len(page.GetMessages()) != 1 ||
		page.GetMessages()[0].GetMessageId().GetValue() != receipt.GetMessageId().GetValue() ||
		!page.GetMessages()[0].GetAcceptedAt().AsTime().Equal(time.Unix(42, 7)) {
		t.Fatalf("generated history page = %v, %v", page, err)
	}
	if _, err := client.ListMessages(ctx, &ListMessagesRequest{Channel: scope}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("generated client lost canonical gRPC status: %v", err)
	}
}

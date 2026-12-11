// Package grpcapi maps gRPC v1 messages to trusted application ports.
// Package grpcapi 将 gRPC v1 消息映射到可信应用端口。
package grpcapi

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/lqepoch/nexvox/api/proto/nexvox/v1"
	"github.com/lqepoch/nexvox/internal/api/contract"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	maxBodyBytes     = 16 * 1024
	maxEncodedBody   = maxBodyBytes - 256
	maxReceiveBytes  = 20 * 1024
	maxResponseBytes = 16 * 1024 * 1024
	maxPageSize      = 1000
	maxCursorBytes   = 2048
)

// Failure carries a stable public outcome chosen by an application port.
// Failure 携带应用端口选择的稳定公开结果。
type Failure contract.Reason

// Error returns the safe public reason.
// Error 返回可公开的安全错误类别。
func (f Failure) Error() string { return string(contract.ForReason(contract.Reason(f)).Reason) }

// Actor identifies the trusted local principal resolved through verified credentials.
// Actor 表示通过已验证凭据解析出的可信本地主体。
type Actor struct {
	Tenant  channel.TenantID
	Subject string
}

// Authenticator verifies a bearer credential and resolves the trusted actor.
// Authenticator 核验 Bearer 凭据并解析可信主体。
type Authenticator interface {
	Authenticate(context.Context, string) (Actor, error)
}

// SendCommand carries the verified actor and the validated world-local request.
// SendCommand 携带已验证主体及通过校验的世界内请求。
type SendCommand struct {
	Actor          Actor
	Channel        channel.WorldChannelKey
	IdempotencyKey string
	Body           string
}

// SendReceipt contains a stable ID and only witnessed evidence visible to the actor.
// SendReceipt 包含稳定标识及主体有权查看的已证实投递事件。
type SendReceipt struct {
	ID       message.ID
	Delivery message.Delivery
}

// Sender owns authoritative permission, acceptance, and replay checks.
// Sender 负责权威权限、接收与重放校验。
type Sender interface {
	SendMessage(context.Context, SendCommand) (SendReceipt, error)
}

// HistoryQuery carries actor and route so every page is independently authorized.
// HistoryQuery 携带主体和路由，确保每页记录单独授权。
type HistoryQuery struct {
	Actor     Actor
	Channel   channel.WorldChannelKey
	PageSize  uint32
	PageToken string
}

// HistoryPage is an immutable approved page from the history port.
// HistoryPage 是历史端口返回的不可变授权分页。
type HistoryPage struct {
	Messages      []message.Envelope
	NextPageToken string
}

// Historian checks current visibility plus actor, route and query binding of each opaque cursor.
// Historian 校验当前可见性以及每个不透明游标的主体、路由和查询绑定。
// It returns the same Failure(contract.NotFound) for absent and concealed routes.
// 路由不存在和被隐藏时均返回 Failure(contract.NotFound)。
type Historian interface {
	ListMessages(context.Context, HistoryQuery) (HistoryPage, error)
}

// Config sets the positive authority time budget and bounded history page sizes.
// Config 配置正数的授权调用时限及有界的历史分页大小。
type Config struct {
	Timeout         time.Duration
	DefaultPageSize uint32
	MaxPageSize     uint32
}

type service struct {
	pb.UnimplementedMessageServiceServer
	auth    Authenticator
	send    Sender
	history Historian
	config  Config
}

// NewServer registers the verified v1 adapter without opening a listener.
// NewServer 注册受校验的 v1 适配器，不开启监听端口。
// All ports must honor context cancellation. Callers must provision appropriate TLS and listener policy.
// 所有端口须响应上下文取消；调用方负责配置适当的 TLS 和监听策略。
func NewServer(auth Authenticator, send Sender, history Historian, config Config, options ...grpc.ServerOption) (*grpc.Server, error) {
	if auth == nil || send == nil || history == nil || config.Timeout <= 0 ||
		config.DefaultPageSize == 0 || config.DefaultPageSize > config.MaxPageSize || config.MaxPageSize > maxPageSize {
		return nil, Failure(contract.Unavailable)
	}
	opts := append(append([]grpc.ServerOption(nil), options...), grpc.MaxRecvMsgSize(maxReceiveBytes), grpc.MaxSendMsgSize(maxResponseBytes))
	server := grpc.NewServer(opts...)
	pb.RegisterMessageServiceServer(server, &service{auth: auth, send: send, history: history, config: config})
	return server, nil
}

func (s *service) SendMessage(ctx context.Context, req *pb.SendMessageRequest) (*pb.SendMessageResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()
	actor, key, err := s.authorizedRoute(ctx, req.GetChannel())
	if err != nil {
		return nil, err
	}
	replayKey, err := message.ParseID(req.GetIdempotencyKey())
	if err != nil || !validBody(req.GetBody()) {
		return nil, public(contract.Invalid)
	}
	if ctx.Err() != nil {
		return nil, public(contract.Unavailable)
	}
	receipt, err := s.send.SendMessage(ctx, SendCommand{
		Actor: actor, Channel: key, IdempotencyKey: replayKey.String(), Body: req.GetBody(),
	})
	// Suppress the late response, not a possible commit. Only a later caller
	// retry with the same logical request and key can recover that receipt.
	// 隐藏迟到的响应，不撤销可能已提交的接收；调用方随后使用相同逻辑请求和键才可恢复回执。
	if ctx.Err() != nil {
		return nil, public(contract.Unavailable)
	}
	if err != nil {
		return nil, safeError(err)
	}
	if receipt.ID.String() == "" || !receipt.Delivery.Has(message.Accepted) {
		return nil, public(contract.Internal)
	}
	milestones := make([]pb.DeliveryMilestone, 0, 5)
	for _, observed := range []struct {
		From message.Milestone
		To   pb.DeliveryMilestone
	}{
		{message.Accepted, pb.DeliveryMilestone_DELIVERY_MILESTONE_ACCEPTED},
		{message.Persisted, pb.DeliveryMilestone_DELIVERY_MILESTONE_PERSISTED},
		{message.Published, pb.DeliveryMilestone_DELIVERY_MILESTONE_PUBLISHED},
		{message.Delivered, pb.DeliveryMilestone_DELIVERY_MILESTONE_DELIVERED},
		{message.Read, pb.DeliveryMilestone_DELIVERY_MILESTONE_READ},
	} {
		if receipt.Delivery.Has(observed.From) {
			milestones = append(milestones, observed.To)
		}
	}
	return &pb.SendMessageResponse{MessageId: &pb.MessageId{Value: receipt.ID.String()}, Milestones: milestones}, nil
}

func (s *service) ListMessages(ctx context.Context, req *pb.ListMessagesRequest) (*pb.ListMessagesResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()
	actor, key, err := s.authorizedRoute(ctx, req.GetChannel())
	if err != nil {
		return nil, err
	}
	size := req.GetPageSize()
	if size == 0 {
		size = s.config.DefaultPageSize
	}
	cursor := req.GetPageToken()
	if size > s.config.MaxPageSize || !validCursor(cursor) {
		return nil, public(contract.Invalid)
	}
	if ctx.Err() != nil {
		return nil, public(contract.Unavailable)
	}
	page, err := s.history.ListMessages(ctx, HistoryQuery{Actor: actor, Channel: key, PageSize: size, PageToken: cursor})
	if ctx.Err() != nil {
		return nil, public(contract.Unavailable)
	}
	if err != nil {
		return nil, safeError(err)
	}
	if len(page.Messages) > int(size) || !validCursor(page.NextPageToken) ||
		(page.NextPageToken != "" && page.NextPageToken == cursor) {
		return nil, public(contract.Internal)
	}
	result := &pb.ListMessagesResponse{Messages: make([]*pb.Message, 0, len(page.Messages)), NextPageToken: page.NextPageToken}
	for _, entry := range page.Messages {
		id, body, at := entry.ID().String(), entry.Body(), entry.AcceptedAt()
		stamp := timestamppb.New(at)
		if id == "" || at.IsZero() || stamp.CheckValid() != nil || len(body) > maxBodyBytes || !utf8.ValidString(body) {
			return nil, public(contract.Internal)
		}
		result.Messages = append(result.Messages, &pb.Message{MessageId: &pb.MessageId{Value: id}, Body: body, AcceptedAt: stamp})
	}
	if proto.Size(result) > maxResponseBytes {
		return nil, public(contract.ResourceExhausted)
	}
	return result, nil
}

func (s *service) authorizedRoute(ctx context.Context, route *pb.WorldChannel) (Actor, channel.WorldChannelKey, error) {
	if ctx.Err() != nil {
		return Actor{}, channel.WorldChannelKey{}, public(contract.Unavailable)
	}
	md, _ := metadata.FromIncomingContext(ctx)
	token, ok := bearer(md.Get("authorization"))
	if !ok {
		return Actor{}, channel.WorldChannelKey{}, public(contract.Unauthenticated)
	}
	actor, err := s.auth.Authenticate(ctx, token)
	if ctx.Err() != nil {
		return Actor{}, channel.WorldChannelKey{}, public(contract.Unavailable)
	}
	if err != nil {
		var failure Failure
		if errors.As(err, &failure) && contract.Reason(failure) == contract.Unauthenticated {
			return Actor{}, channel.WorldChannelKey{}, public(contract.Unauthenticated)
		}
		return Actor{}, channel.WorldChannelKey{}, public(contract.Unavailable)
	}
	if _, err := message.ParseID(actor.Subject); err != nil || actor.Tenant.String() == "" {
		return Actor{}, channel.WorldChannelKey{}, public(contract.Unauthenticated)
	}
	tenant, tenantErr := channel.ParseTenantID(route.GetTenantId().GetValue())
	world, worldErr := channel.ParseWorldID(route.GetWorldId().GetValue())
	id, idErr := channel.ParseChannelID(route.GetChannelId().GetValue())
	if tenantErr != nil || worldErr != nil || idErr != nil {
		return Actor{}, channel.WorldChannelKey{}, public(contract.Invalid)
	}
	if tenant != actor.Tenant {
		return Actor{}, channel.WorldChannelKey{}, public(contract.NotFound)
	}
	key, err := channel.NewWorldChannelKey(tenant, world, id)
	if err != nil {
		return Actor{}, channel.WorldChannelKey{}, public(contract.Invalid)
	}
	return actor, key, nil
}

func bearer(values []string) (string, bool) {
	if len(values) != 1 {
		return "", false
	}
	scheme, raw, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || len(raw) == 0 || len(raw) > maxBodyBytes {
		return "", false
	}
	token := strings.TrimRight(raw, "=")
	if token == "" {
		return "", false
	}
	for i := 0; i < len(token); i++ {
		c := token[i]
		if !alphaNum(c) && !strings.ContainsRune("-._~+/", rune(c)) {
			return "", false
		}
	}
	return raw, true
}

func alphaNum(c byte) bool {
	return 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9'
}

func validCursor(cursor string) bool {
	if len(cursor) > maxCursorBytes {
		return false
	}
	for i := 0; i < len(cursor); i++ {
		c := cursor[i]
		if !alphaNum(c) && !strings.ContainsRune("-._~", rune(c)) {
			return false
		}
	}
	return true
}

func validBody(body string) bool {
	if len(body) > maxBodyBytes || !utf8.ValidString(body) {
		return false
	}
	// Bound escaped JSON as well: accepted messages use a capped realtime publication wire.
	// 同时限制 JSON 转义后的大小：已接收消息使用有上限的实时发布载荷。
	encoded, err := json.Marshal(body)
	return err == nil && len(encoded) <= maxEncodedBody
}

func safeError(err error) error {
	var failure Failure
	if errors.As(err, &failure) {
		return public(contract.Reason(failure))
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return public(contract.Unavailable)
	}
	return public(contract.Internal)
}

func public(reason contract.Reason) error {
	wire := contract.ForReason(reason)
	code := codes.Internal
	switch wire.GRPC {
	case "INVALID_ARGUMENT":
		code = codes.InvalidArgument
	case "UNAUTHENTICATED":
		code = codes.Unauthenticated
	case "NOT_FOUND":
		code = codes.NotFound
	case "PERMISSION_DENIED":
		code = codes.PermissionDenied
	case "UNAVAILABLE":
		code = codes.Unavailable
	case "RESOURCE_EXHAUSTED":
		code = codes.ResourceExhausted
	case "FAILED_PRECONDITION":
		code = codes.FailedPrecondition
	}
	return status.Error(code, string(wire.Reason))
}

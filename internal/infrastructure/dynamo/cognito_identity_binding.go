package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const cognitoBindingSchema = "nexvox-cognito-identity-binding-v1"

// CognitoBindingClient is limited to one exact point-read operation.
// CognitoBindingClient 仅支持一项确切点读操作。
type CognitoBindingClient interface {
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
}

// CognitoBindingConfig selects an independently approved issuer, tenant and directory table.
// CognitoBindingConfig 选择独立批准的签发方、租户及目录数据表。
type CognitoBindingConfig struct {
	Issuer  string
	Tenant  channel.TenantID
	Table   string
	Timeout time.Duration
}

// CognitoBindingResolver reads an independently provisioned identity directory.
// CognitoBindingResolver 读取独立配置的身份目录。
// It does not verify credentials, provision bindings or revoke issued sessions.
// 不验证凭据、不配置关联或撤销已签发会话。
type CognitoBindingResolver struct {
	cfg    CognitoBindingConfig
	client CognitoBindingClient
}

var _ identity.Resolver = (*CognitoBindingResolver)(nil)

// NewCognitoBindingResolver requires a fixed issuer and dedicated read-only directory client.
// NewCognitoBindingResolver 要求固定签发方及专用只读目录客户端。
func NewCognitoBindingResolver(cfg CognitoBindingConfig, client CognitoBindingClient) (*CognitoBindingResolver, error) {
	u, err := url.Parse(cfg.Issuer)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" ||
		strings.Contains(cfg.Issuer, "#") || !bindingComponent(cfg.Issuer, 512) ||
		cfg.Tenant.String() == "" || !validSessionAuthorityTable(cfg.Table) || cfg.Timeout <= 0 || cfg.Timeout > 3*time.Second || client == nil {
		return nil, identity.ErrInvalidConfig
	}
	return &CognitoBindingResolver{cfg: cfg, client: client}, nil
}

// ResolveBinding reads the exact previously verified issuer-subject pair.
// ResolveBinding 读取此前已验证的确切签发方和主体对。
func (r *CognitoBindingResolver) ResolveBinding(ctx context.Context, external identity.IssuerSubject) (identity.Binding, error) {
	if external.Issuer != r.cfg.Issuer || !bindingComponent(external.Subject, 256) {
		return identity.Binding{}, identity.ErrNoBinding
	}
	if ctx == nil {
		return identity.Binding{}, identity.ErrUnavailable
	}
	op, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()
	if !bindingLookupTimely(op, time.Now()) {
		return identity.Binding{}, identity.ErrUnavailable
	}
	key := cognitoBindingKey(external)
	started := time.Now().UTC()
	out, err := r.client.GetItem(op, &dynamodb.GetItemInput{
		TableName: aws.String(r.cfg.Table), Key: key, ConsistentRead: aws.Bool(true),
	}, singleAttempt)
	finished := time.Now()
	if err != nil || out == nil || !bindingLookupTimely(op, finished) || finished.UTC().Before(started) {
		return identity.Binding{}, identity.ErrUnavailable
	}
	if len(out.Item) == 0 {
		return identity.Binding{}, identity.ErrNoBinding
	}
	row := out.Item
	user, userErr := identity.ParseUserID(protectedText(row["account"]))
	active, ok := row["active"].(*types.AttributeValueMemberBOOL)
	until := protectedTime(row["valid_ns"])
	if len(row) != 9 || !protectedExactKey(row, key) || protectedText(row["schema"]) != cognitoBindingSchema ||
		protectedText(row["issuer"]) != external.Issuer || protectedText(row["subject"]) != external.Subject ||
		protectedText(row["tenant"]) != r.cfg.Tenant.String() || userErr != nil || !ok || active == nil || until.IsZero() {
		return identity.Binding{}, identity.ErrUnavailable
	}
	if !active.Value || !finished.Before(until) {
		return identity.Binding{}, identity.ErrNoBinding
	}
	// A strong lookup can occur anywhere inside this interval; use its earliest bound.
	// 强一致查询可能发生在该区间内任何时刻，保守采用最早时刻。
	return identity.Binding{External: external, Tenant: r.cfg.Tenant, User: user, ObservedAt: started, ValidUntil: until}, nil
}

func cognitoBindingKey(external identity.IssuerSubject) map[string]types.AttributeValue {
	// The NUL separator cannot occur inside either validated component.
	// 两个经校验的组成部分都不允许含有 NUL 分隔符。
	digest := sha256.Sum256([]byte(external.Issuer + "\x00" + external.Subject))
	return map[string]types.AttributeValue{"pk": protectedS("cognito-binding#" + hex.EncodeToString(digest[:])), "sk": protectedS("v1")}
}

func bindingComponent(raw string, max int) bool {
	if len(raw) == 0 || len(raw) > max || !utf8.ValidString(raw) || strings.TrimSpace(raw) != raw {
		return false
	}
	for _, c := range raw {
		if unicode.IsControl(c) {
			return false
		}
	}
	return true
}

func bindingLookupTimely(ctx context.Context, now time.Time) bool {
	deadline, bounded := ctx.Deadline()
	return bounded && ctx.Err() == nil && now.Before(deadline)
}

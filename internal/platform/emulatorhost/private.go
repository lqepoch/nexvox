package emulatorhost

import (
	"context"
	"strconv"
	"strings"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const (
	privateFixedPairs     = "fixed-pair-v1"
	privateDirectoryPairs = "directory-pairs-v1"
)

type privateOperations interface {
	Send(context.Context, identity.SessionReference, privatepolicy.PeerReference, message.ID, string) (privatemessage.Receipt, error)
	ReadRecent(context.Context, identity.SessionReference, privatepolicy.PeerReference, int) ([]dynamo.PrivateHistoryResult, error)
}

type privateConfig struct {
	Mode      string             `json:"mode"`
	Authority string             `json:"authority_table"`
	Messages  string             `json:"messages_table"`
	Writer    string             `json:"writer_id"`
	Epoch     string             `json:"writer_epoch"`
	First     *privateMemberJSON `json:"first"`
	Second    *privateMemberJSON `json:"second"`
}

type privateMemberJSON struct {
	Account     string `json:"account"`
	Reference   string `json:"reference"`
	Incarnation string `json:"incarnation"`
}

func (c privateConfig) complete() bool {
	const prefix = "nexvox-private-test-"
	if !strings.HasPrefix(c.Authority, prefix) || !strings.HasPrefix(c.Messages, prefix) ||
		len(c.Authority) == len(prefix) || len(c.Messages) == len(prefix) || c.Authority == c.Messages ||
		c.Writer == "" || c.Epoch == "" {
		return false
	}
	switch c.Mode {
	case privateFixedPairs:
		return c.First != nil && c.Second != nil &&
			c.First.Account != "" && c.Second.Account != "" && c.First.Reference != "" && c.Second.Reference != "" &&
			c.First.Incarnation != "" && c.Second.Incarnation != ""
	case privateDirectoryPairs:
		return c.First == nil && c.Second == nil
	default:
		return false
	}
}

func (p privateMemberJSON) parse(tenant channel.TenantID) (dynamo.PrivateRouteMember, error) {
	account, ae := channel.NewPrivateParticipant(tenant, p.Account)
	reference, re := privatepolicy.ParsePeerReference(p.Reference)
	incarnation, ie := message.ParseID(p.Incarnation)
	if ae != nil || re != nil || ie != nil {
		return dynamo.PrivateRouteMember{}, errConfig
	}
	return dynamo.PrivateRouteMember{Participant: account, Reference: reference, Incarnation: incarnation}, nil
}

func (c config) privateTest(ctx context.Context, client dynamo.SessionAuthorityClient, cfg identity.Config, keys identity.LocalCognitoKeys) (*protectedruntime.PrivateTestConfig, func(), error) {
	p := c.Private
	if p == nil {
		return nil, func() {}, nil
	}
	for _, table := range []string{c.AuthorityTable, c.DirectoryTable, c.MessagesTable} {
		if table == p.Authority || table == p.Messages {
			return nil, nil, errConfig
		}
	}
	writer, we := message.ParseID(p.Writer)
	epoch, ee := strconv.ParseUint(p.Epoch, 10, 64)
	if !p.complete() || we != nil || ee != nil || epoch == 0 || strconv.FormatUint(epoch, 10) != p.Epoch {
		return nil, nil, errConfig
	}
	authority, err := dynamo.NewSessionAuthority(p.Authority, client)
	if err != nil {
		return nil, nil, errConfig
	}
	sender, err := dynamo.NewPrivateSend(authority, p.Messages, cfg.Tenant, writer, epoch)
	if err != nil {
		return nil, nil, errConfig
	}
	history, err := dynamo.NewPrivateHistory(authority, p.Messages, cfg.Tenant)
	if err != nil {
		return nil, nil, errConfig
	}
	var route privateOperations
	var markers *dynamo.OwnedPrivateMarkerReferences
	var audienceName string
	switch p.Mode {
	case privateFixedPairs:
		first, fe := p.First.parse(cfg.Tenant)
		second, se := p.Second.parse(cfg.Tenant)
		if fe != nil || se != nil {
			return nil, nil, errConfig
		}
		route, err = dynamo.NewFixedPrivateRoute(sender, history, first, second)
		audienceName = "nexvox-local-private-v1"
	case privateDirectoryPairs:
		dynamic, selectionErr := dynamo.NewAuthoritativePrivateRoute(sender, history)
		if selectionErr != nil {
			return nil, nil, errConfig
		}
		markers, err = dynamo.NewOwnedPrivateMarkerReferences(dynamic)
		route = dynamic
		audienceName = "nexvox-local-private-directory-v1"
	}
	if err != nil || route == nil {
		return nil, nil, errConfig
	}
	directory, err := dynamo.NewPrivateCognitoDirectory(authority, cfg.Cognito.Issuer, cfg.Tenant)
	if err != nil {
		return nil, nil, errConfig
	}
	cfg.Resolver = directory
	authOwner, stopAuth := context.WithCancel(ctx)
	accounts, err := identity.StartCognitoLocal(authOwner, cfg, keys)
	if err != nil {
		stopAuth()
		return nil, nil, errRuntime
	}
	release := func() {
		stopAuth()
		drain, done := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer done()
		_ = accounts.Close(drain)
	}
	issuer, _ := message.ParseID("nexvox-protected-emulator")
	audience, _ := message.ParseID(audienceName)
	sessions, err := identity.NewPrivateAnchorSessions(accounts, authority, identity.SessionConfig{
		Tenant: cfg.Tenant, Issuer: issuer, Audience: audience, Lifetime: localSessionLifetime, Timeout: time.Second,
	})
	if err != nil {
		release()
		return nil, nil, errConfig
	}
	operations := httpapi.PrivateTestOperations{
		Send: func(call context.Context, ref identity.SessionReference, p httpapi.PrivateTestRequest, key message.ID, body string) (message.ID, error) {
			receipt, err := route.Send(call, ref, p.Peer, key, body)
			return receipt.ID, err
		},
		Read: func(call context.Context, ref identity.SessionReference, p httpapi.PrivateTestRequest, limit int) ([]httpapi.PrivateTestMessage, error) {
			var items []dynamo.PrivateHistoryResult
			var reference string
			var err error
			if markers == nil {
				items, err = route.ReadRecent(call, ref, p.Peer, limit)
			} else {
				items, reference, err = markers.ReadRecent(call, ref, p.Peer, limit)
			}
			if err != nil {
				return nil, err
			}
			result := make([]httpapi.PrivateTestMessage, 0, len(items))
			for i, item := range items {
				value := httpapi.PrivateTestMessage{ID: item.ID, Body: item.Body}
				if i == 0 {
					value.ReadReference = reference
				}
				result = append(result, value)
			}
			return result, nil
		},
	}
	if markers != nil {
		operations.Acknowledge = func(ctx context.Context, ref identity.SessionReference, p httpapi.PrivateTestRequest, token string) error {
			return markers.Acknowledge(ctx, ref, p.Peer, token)
		}
	}
	return &protectedruntime.PrivateTestConfig{Sessions: sessions, Timeout: 3 * time.Second, Operations: operations}, release, nil
}

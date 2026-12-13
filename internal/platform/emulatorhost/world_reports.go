package emulatorhost

import (
	"context"
	"encoding/base64"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
)

type worldReportConfig struct {
	Table             string `json:"cases_table"`
	OperatorDirectory string `json:"operator_directory_table"`
	ClientID          string `json:"operator_client_id"`
	Scope             string `json:"operator_scope"`
	Key               string `json:"case_key"`
	RetentionSeconds  uint32 `json:"retention_seconds"`
}

func reportKey(raw string) ([32]byte, bool) {
	var key [32]byte
	if len(raw) != base64.RawURLEncoding.EncodedLen(len(key)) {
		return key, false
	}
	value, err := base64.RawURLEncoding.Strict().DecodeString(raw)
	if err != nil || len(value) != len(key) || base64.RawURLEncoding.EncodeToString(value) != raw {
		return key, false
	}
	copy(key[:], value)
	clear(value)
	return key, key != ([32]byte{})
}

func (r worldReportConfig) complete() bool {
	_, appErr := message.ParseID(r.ClientID)
	_, keyOK := reportKey(r.Key)
	return appErr == nil && keyOK && r.Table != "" && r.OperatorDirectory != "" && r.Table != r.OperatorDirectory &&
		r.Scope != "" && len(r.Scope) <= 128 && !strings.ContainsAny(r.Scope, " \t\r\n") &&
		r.RetentionSeconds >= 60 && r.RetentionSeconds <= 24*60*60
}

func (c config) worldReports(owner context.Context, client *dynamodb.Client, player identity.Config, source identity.LocalCognitoKeys,
	route channel.WorldChannelKey, from time.Time,
) (*protectedruntime.WorldReportConfig, func(), error) {
	r := c.Reports
	if r == nil {
		return nil, func() {}, nil
	}
	for _, table := range []string{c.AuthorityTable, c.MessagesTable, c.DirectoryTable} {
		if table == r.Table || table == r.OperatorDirectory {
			return nil, nil, errConfig
		}
	}
	key, ok := reportKey(r.Key)
	if !ok {
		return nil, nil, errConfig
	}
	store, err := dynamo.NewOwnedWorldReports(client, c.AuthorityTable, c.MessagesTable, r.Table,
		route, key, from, time.Duration(r.RetentionSeconds)*time.Second)
	clear(key[:])
	if err != nil {
		return nil, nil, errConfig
	}
	resolver, err := dynamo.NewCognitoBindingResolver(dynamo.CognitoBindingConfig{
		Issuer: player.Cognito.Issuer, Tenant: route.Tenant(), Table: r.OperatorDirectory, Timeout: time.Second,
	}, client)
	if err != nil {
		return nil, nil, errConfig
	}
	admin := player
	admin.Cognito.ClientID, admin.Cognito.RequiredScopes, admin.Resolver = r.ClientID, []string{r.Scope}, resolver
	ctx, stop := context.WithCancel(owner)
	auth, err := identity.StartCognitoLocal(ctx, admin, source)
	if err != nil {
		stop()
		return nil, nil, errRuntime
	}
	closeOwned := func() {
		stop()
		closing, cancel := context.WithTimeout(context.WithoutCancel(owner), 2*time.Second)
		defer cancel()
		_ = auth.Close(closing)
	}
	return &protectedruntime.WorldReportConfig{AuthenticateOperator: auth.Authenticate,
		Submit: store.Submit, List: store.ListCases, Evidence: store.ViewEvidence, Resolve: store.ResolveCase}, closeOwned, nil
}

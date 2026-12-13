package emulatorhost

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"

	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/identity/cognito"
	"github.com/lqepoch/nexvox/internal/infrastructure/awsemulator"
	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
	"github.com/lqepoch/nexvox/internal/service/history"
)

const localSessionLifetime = 30 * time.Second

var errRuntime = errors.New("protected emulator runtime failed")

// Run serves one explicitly configured local profile until its owner stops it.
// Run 服务一个显式配置的本地配置，直至其所有者停止它。
func Run(ctx context.Context, input io.Reader, output io.Writer) error {
	if ctx == nil || ctx.Err() != nil || output == nil {
		return errConfig
	}
	c, err := readConfig(input)
	if err != nil {
		return errConfig
	}
	bind, err := netip.ParseAddrPort(c.Listen)
	if err != nil || bind.String() != c.Listen || bind.Addr() != netip.MustParseAddr("127.0.0.1") ||
		!filepath.IsAbs(c.EmulatorDirectory) || !strings.HasPrefix(c.Pool, awsemulator.Region+"_") ||
		c.AuthorityTable == c.DirectoryTable || c.AuthorityTable == c.MessagesTable || c.DirectoryTable == c.MessagesTable {
		return errConfig
	}
	tenant, te := channel.ParseTenantID(c.Tenant)
	world, we := channel.ParseWorldID(c.World)
	room, ce := channel.ParseChannelID(c.Channel)
	route, re := channel.NewWorldChannelKey(tenant, world, room)
	cert, err := tls.X509KeyPair([]byte(c.Certificate), []byte(c.PrivateKey))
	if te != nil || we != nil || ce != nil || re != nil || err != nil {
		return errConfig
	}
	var snapshotFrom time.Time
	if c.WorldRole == servingSnapshotWriter {
		snapshotFrom, err = time.Parse(time.RFC3339Nano, c.SnapshotFrom)
		now := time.Now()
		if err != nil || !snapshotFrom.Before(now) || now.Sub(snapshotFrom) > time.Hour {
			return errConfig
		}
	}
	trust := x509.NewCertPool()
	if !trust.AppendCertsFromPEM([]byte(c.BrokerCA)) {
		return errConfig
	}
	broker, err := valkey.NewProtectedLoopbackStatic(valkey.Config{
		Mode: valkey.Standalone, Endpoints: []string{c.BrokerEndpoint}, Namespace: c.BrokerNamespace,
		TLS:            &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: trust},
		ConnectTimeout: 2 * time.Second, IOTimeout: 2 * time.Second, PresenceTTL: time.Minute,
	}, c.BrokerUsername, c.BrokerPassword)
	if err != nil {
		return errConfig
	}
	owner, cancel := context.WithCancel(ctx)
	defer cancel()
	source, err := awsemulator.Open(owner, c.EmulatorDirectory)
	if err != nil {
		return errRuntime
	}
	defer source.Close()
	client := dynamodb.NewFromConfig(source.SDK())
	issuer := "https://cognito-idp." + awsemulator.Region + ".amazonaws.com/" + c.Pool
	directoryConfig := dynamo.CognitoBindingConfig{
		Issuer: issuer, Tenant: tenant, Table: c.DirectoryTable, Timeout: time.Second,
	}
	var authority *dynamo.SessionAuthority
	var directory *dynamo.CognitoBindingResolver
	var subs *dynamo.ProtectedWorldSubscription
	var writer *dynamo.ProtectedWorldAppender
	dueOnly := c.WorldRole == servingDueWriter || c.WorldRole == servingSnapshotWriter
	if c.WorldRole == servingGateway {
		tables, err := dynamo.NewGatewayTables(client, c.AuthorityTable, directoryConfig)
		if err != nil {
			return errConfig
		}
		authority, directory, subs = tables.Authority, tables.Directory, tables.Subscriptions
	} else {
		tables, err := dynamo.NewRuntimeTables(client, c.AuthorityTable, c.MessagesTable)
		if err != nil {
			return errConfig
		}
		authority = tables.Authority
		if c.WorldReplyEnabled {
			writer, err = dynamo.NewReplyEnabledProtectedWorldAppender(tables.Messages, c.AuthorityTable, snapshotFrom)
		} else if dueOnly {
			writer, err = dynamo.NewAudienceFencedProtectedWorldAppender(tables.Messages, c.AuthorityTable)
		} else {
			writer, err = dynamo.NewRouteFencedProtectedWorldAppender(tables.Messages, c.AuthorityTable)
		}
		if err != nil {
			return errConfig
		}
		subs, err = dynamo.NewProtectedWorldSubscription(c.AuthorityTable, client)
		if err != nil {
			return errConfig
		}
		directory, err = dynamo.NewCognitoBindingResolver(directoryConfig, client)
		if err != nil {
			return errConfig
		}
	}
	registry, err := authority.NewReadOnlyLocalRegistry(tenant, sessionregistry.Config{
		GlobalLimit: 256, PerUserLimit: 8, ConcurrentNotify: 4, Timeout: time.Second,
		RetryDelay: time.Second, FreshnessLease: 3 * time.Second, Now: time.Now,
	})
	if err != nil {
		return errConfig
	}

	identityConfig := identity.Config{
		Cognito: cognito.Config{Issuer: issuer, ClientID: c.ClientID, RequiredScopes: []string{c.Scope}, MaxKeyAge: 2 * time.Minute},
		Tenant:  tenant, Resolver: directory, RefreshInterval: 30 * time.Second,
		RefreshTimeout: 2 * time.Second, BindingTimeout: time.Second, MaxBindingAge: localSessionLifetime,
	}
	auth, err := identity.StartCognitoLocal(owner, identityConfig, source)
	if err != nil {
		return errRuntime
	}
	defer func() {
		cancel()
		stop, close := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer close()
		_ = auth.Close(stop)
	}()
	private, releasePrivate, err := c.privateMount(owner, client, identityConfig, source)
	if err != nil {
		return err
	}
	defer releasePrivate()
	events, releaseEvents, err := c.timedEvents(owner, client, identityConfig.Cognito.Issuer, tenant, world, source, broker)
	if err != nil {
		return err
	}
	defer releaseEvents()
	reports, releaseReports, err := c.worldReports(owner, client, identityConfig, source, route, snapshotFrom)
	if err != nil {
		return err
	}
	defer releaseReports()

	listener, err := (&net.ListenConfig{}).Listen(owner, "tcp4", bind.String())
	if err != nil {
		return errRuntime
	}
	sessionIssuer, _ := message.ParseID("nexvox-protected-emulator")
	sessionAudience, _ := message.ParseID("nexvox-local-world")
	group, err := c.groupTest(client)
	if err != nil {
		_ = listener.Close()
		return err
	}
	audience := &protectedruntime.WorldAudienceConfig{
		Route: route, Read: subs.Observe, Broker: broker,
		Timing: worldruntime.AudienceConfig{Refresh: 100 * time.Millisecond, Timeout: 200 * time.Millisecond, Lease: 650 * time.Millisecond},
	}
	var worldSend *protectedruntime.WorldSendConfig
	if writer != nil {
		var streamClient *dynamodbstreams.Client
		if !dueOnly {
			streamClient = dynamodbstreams.NewFromConfig(source.SDK())
		}
		if dueOnly {
			audience.DueRepair = func(prepare context.Context, exact channel.WorldChannelKey, scope worldruntime.ProtectedAudienceDispatchScope) (func(context.Context) error, error) {
				if prepare.Err() != nil || exact != route || scope == nil {
					return nil, errRuntime
				}
				return func(life context.Context) error {
					return writer.RunOwnedAudienceDue(life, client, client, c.AuthorityTable, exact, scope)
				}, nil
			}
		} else if c.WorldRole == servingLeasedWriter {
			audience.LeasedStream = func(prepare context.Context, exact channel.WorldChannelKey, scope worldruntime.ProtectedDispatchScope) (func(context.Context) error, error) {
				if prepare.Err() != nil || exact != route || scope == nil {
					return nil, errRuntime
				}
				return func(life context.Context) error {
					return writer.RunOwnedLeasedWorldTopology(life, streamClient, client, c.AuthorityTable, c.StreamARN, c.Shard, "formal-emulator-leased-writer", exact, scope)
				}, nil
			}
		} else {
			audience.Dispatch = writer
			audience.Stream = func(prepare context.Context, exact channel.WorldChannelKey, dispatch func(context.Context, channel.WorldChannelKey, message.ID, string) error) (func(context.Context) error, error) {
				shard, err := writer.OpenProtectedWorldShard(prepare, streamClient, c.StreamARN, c.Shard, exact, "formal-emulator-host", "", dispatch)
				if err != nil {
					return nil, err
				}
				if _, err := shard.RestoreCheckpoint(prepare); err != nil {
					return nil, err
				}
				return func(life context.Context) error {
					_, err := shard.Run(life, 150*time.Millisecond)
					return err
				}, nil
			}
		}
		worldSend = &protectedruntime.WorldSendConfig{
			// The local route policy admits only the exact sealed actor scope; DynamoDB independently checks the current send grant.
			// 本地路由策略只接纳确切的密封主体范围；DynamoDB 独立核验当前发送授权。
			Authorize: func(call context.Context, actor identity.ProtectedActor, target channel.WorldChannelKey) error {
				if call.Err() != nil || target != route || actor.Tenant != tenant || actor.World != world ||
					actor.Account.String() == "" || actor.Character.String() == "" || actor.Generation == 0 {
					return send.ErrDenied
				}
				return nil
			},
			Append: writer, Timeout: 3 * time.Second, Settings: send.Config{
				Now: time.Now, Timeout: 2 * time.Second, NewID: func(context.Context) (message.ID, error) {
					return message.ParseID("m-" + rand.Text())
				},
			},
		}
	}
	var worldBootstrap *protectedruntime.WorldBootstrapConfig
	if c.WorldRole == servingSnapshotWriter {
		from := snapshotFrom
		worldBootstrap = &protectedruntime.WorldBootstrapConfig{
			Timeout: 4 * time.Second, SharedPositionSync: c.SnapshotPositionSync == ownedSharedPosition,
			Load: func(call context.Context, ref identity.SessionReference, exact channel.WorldChannelKey, revision uint64, through time.Time) (durablehistory.Page, error) {
				empty := durablehistory.Page{}
				active, valid := ref.Initial()
				if !valid || call.Err() != nil || exact != route || revision == 0 || through.Before(from) || through.Sub(from) > time.Hour {
					return empty, history.ErrNotFound
				}
				layout := dynamo.HistoryLayout{Route: exact, Epoch: 1, Shards: 4, AudienceRevision: revision}
				window := dynamo.HistoryWindow{From: from, Through: through}
				reader, err := dynamo.NewOwnedWorldSnapshotReader(client, c.AuthorityTable, c.MessagesTable, ref, layout, window)
				if err != nil {
					return empty, err
				}
				return reader.Read(call, durablehistory.Request{Actor: history.Actor{Tenant: active.Actor.Tenant, Subject: active.Actor.Character.String()},
					Route: exact, Window: history.Filter(window), PageSize: 24})
			},
		}
		if c.WorldReplyEnabled {
			worldBootstrap.Replies = writer.ReadWorldReplyContext
		}
	}
	host, err := protectedruntime.Start(owner, listener, protectedruntime.Config{
		Accounts: auth, Sessions: authority, Authorize: subs.Authorize, Certificate: cert, LocalRegistry: registry,
		Session:  identity.SessionConfig{Tenant: tenant, Issuer: sessionIssuer, Audience: sessionAudience, Lifetime: localSessionLifetime, Timeout: time.Second},
		Exchange: 2 * time.Second, ReadHeader: time.Second, ReadRequest: 2 * time.Second,
		Write: 4 * time.Second, Idle: 3 * time.Second, Drain: 3 * time.Second,
		IdleRecheck: &protectedruntime.IdleRecheckConfig{Interval: 100 * time.Millisecond, Budget: 200 * time.Millisecond, Batch: 32},
		PrivateTest: private.test, PrivateInbox: private.inbox, GroupTest: group, TimedEvents: events,
		WorldAudience: audience, WorldSend: worldSend, WorldBootstrap: worldBootstrap, WorldReports: reports,
	})
	if err != nil {
		return errRuntime
	}
	if _, err := fmt.Fprintf(output, "protected emulator listening on https://%s\n", host.Addr()); err != nil {
		cancel()
		_ = host.Wait()
		return errRuntime
	}
	if err := host.Wait(); err != nil {
		return errRuntime
	}
	return nil
}

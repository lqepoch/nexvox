package emulatorhost

import (
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/internal/platform/protectedruntime"
)

type groupTestConfig struct {
	Mode    string `json:"mode"`
	Kind    string `json:"kind"`
	Channel string `json:"channel"`
}

func (g groupTestConfig) kind() channel.ChannelKind {
	switch g.Kind {
	case "guild":
		return channel.KindGuild
	case "alliance":
		return channel.KindAlliance
	case "party":
		return channel.KindParty
	case "raid":
		return channel.KindRaid
	default:
		return 0
	}
}

func (g groupTestConfig) complete() bool {
	_, err := channel.ParseChannelID(g.Channel)
	return g.Mode == "single-ephemeral-v1" && g.kind().Valid() && err == nil
}

func (c config) groupTest(client dynamo.SessionAuthorityClient) (*protectedruntime.GroupTestConfig, error) {
	if c.Group == nil {
		return nil, nil
	}
	route, routeErr := channel.ParseWorldRoutingKey(c.Group.kind(), c.Tenant, c.World, c.Group.Channel)
	authority, err := dynamo.NewProtectedGroupSubscription(c.AuthorityTable, client)
	if err != nil || routeErr != nil || !c.Group.complete() {
		return nil, errConfig
	}
	return &protectedruntime.GroupTestConfig{
		Route: route, Observe: authority.Observe, AuthorizeSend: authority.AuthorizeSend, Lease: 900 * time.Millisecond, Timeout: 3 * time.Second,
	}, nil
}

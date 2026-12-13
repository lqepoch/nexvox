package worldruntime

import (
	"strconv"
	"strings"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const audiencePrefix = "protected:world:"

// MaxAudienceTopicBytes is separate from the unchanged ordinary World topic limit.
// MaxAudienceTopicBytes 独立于保持不变的普通世界频道主题长度上限。
const MaxAudienceTopicBytes = len(audiencePrefix) + 3*channel.MaxIDBytes + len(":::r") + 20

// AudienceTopic is the exact physical topic for a protected World grant revision.
// AudienceTopic 返回受保护世界频道授权版本的确切物理主题。
func AudienceTopic(route channel.WorldChannelKey, revision uint64) (string, error) {
	if !route.Valid() || revision == 0 {
		return "", channel.ErrInvalidID
	}
	return audiencePrefix + route.Tenant().String() + ":" + route.World().String() + ":" +
		route.Channel().String() + ":r" + strconv.FormatUint(revision, 10), nil
}

// ParseAudienceTopic accepts only one canonical protected spelling and never falls back to ordinary World.
// ParseAudienceTopic 只接受一种规范的受保护拼写，绝不回退到普通世界频道。
func ParseAudienceTopic(raw string) (channel.WorldChannelKey, uint64, error) {
	var empty channel.WorldChannelKey
	rest, ok := strings.CutPrefix(raw, audiencePrefix)
	if !ok || len(raw) > MaxAudienceTopicBytes {
		return empty, 0, channel.ErrInvalidID
	}
	tenant, rest, a := strings.Cut(rest, ":")
	world, rest, b := strings.Cut(rest, ":")
	room, suffix, c := strings.Cut(rest, ":")
	digits, d := strings.CutPrefix(suffix, "r")
	if !a || !b || !c || !d || len(digits) == 0 || len(digits) > 20 || digits[0] < '1' || digits[0] > '9' {
		return empty, 0, channel.ErrInvalidID
	}
	revision, re := strconv.ParseUint(digits, 10, 64)
	ti, te := channel.ParseTenantID(tenant)
	wi, we := channel.ParseWorldID(world)
	ri, ce := channel.ParseChannelID(room)
	if re != nil || te != nil || we != nil || ce != nil {
		return empty, 0, channel.ErrInvalidID
	}
	route, err := channel.NewWorldChannelKey(ti, wi, ri)
	return route, revision, err
}

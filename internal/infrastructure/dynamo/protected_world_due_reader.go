package dynamo

import (
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// The repair reader belongs to one trusted route, not a caller's arbitrary partition key.
// 修复读取器只归属一个可信路由，不接受调用方提供的任意分区键。
type protectedWorldDueReader struct {
	client        dueQueryClient
	table         string
	route         channel.WorldChannelKey
	key           [32]byte
	audienceBound bool
}

type protectedWorldDuePage struct {
	wakes []ProtectedWorldWake
	next  *dueCheckpoint
}

func newProtectedWorldDueReader(client dueQueryClient, table string, route channel.WorldChannelKey, key [32]byte) (*protectedWorldDueReader, error) {
	return newScopedProtectedDueReader(client, table, route, key, false)
}

func newScopedProtectedDueReader(client dueQueryClient, table string, route channel.WorldChannelKey, key [32]byte, audienceBound bool) (*protectedWorldDueReader, error) {
	if client == nil || !validTable(table) || !route.Valid() || key == ([32]byte{}) {
		return nil, errDuePlan
	}
	return &protectedWorldDueReader{client: client, table: table, route: route, key: key, audienceBound: audienceBound}, nil
}

// lanePage returns advisory wakes only. No claimed state or message data is read here.
// lanePage 只返回辅助唤醒，不读取认领状态或消息数据。
func (r *protectedWorldDueReader) lanePage(ctx context.Context, lane uint8, cutoff time.Time, epoch uint64, resume *dueCheckpoint) (protectedWorldDuePage, error) {
	ns, err := dueNanos(cutoff)
	if r == nil || ctx == nil || lane >= maxDueShards || epoch == 0 || err != nil {
		return protectedWorldDuePage{}, errDuePlan
	}
	p := duePage{lane: dueLane{shard: lane}, partition: protectedDuePartition(r.route, lane, r.audienceBound),
		cutoff: ns, upper: fmt.Sprintf("%019d#~", ns), epoch: epoch, limit: duePageLimit}
	if resume != nil {
		expected, err := r.seal(p, p.partition, resume.after)
		if err != nil || !hmac.Equal(expected.mac[:], resume.mac[:]) {
			return protectedWorldDuePage{}, errDuePlan
		}
		p.after = resume.after
	}
	schema := protectedWorldDueSchema
	if r.audienceBound {
		schema = protectedAudienceDueSchema
	}
	got, err := readDuePage(ctx, r.client, r.table, p,
		dueProjection{revision: "send_grant_revision", schema: schema, audienceBound: r.audienceBound}, r.seal)
	if err != nil {
		return protectedWorldDuePage{}, err
	}
	out := protectedWorldDuePage{wakes: make([]ProtectedWorldWake, 0, len(got.hints)), next: got.continuation}
	seen := make(map[message.ID]bool, len(got.hints))
	for _, hint := range got.hints {
		if seen[hint.id] {
			return protectedWorldDuePage{}, errDueUnavailable
		}
		stamp, err := hint.when.MarshalText()
		if err != nil {
			return protectedWorldDuePage{}, errDueUnavailable
		}
		out.wakes = append(out.wakes, ProtectedWorldWake{Route: r.route, MessageID: hint.id, revision: hint.revision, audienceRevision: hint.audienceRevision, accepted: string(stamp)})
		seen[hint.id] = true
	}
	return out, nil
}

func (r *protectedWorldDueReader) seal(page duePage, partition, after string) (dueCheckpoint, error) {
	if page.lane.shard >= maxDueShards || page.partition != protectedDuePartition(r.route, page.lane.shard, r.audienceBound) ||
		page.partition != partition || page.epoch == 0 || page.limit != duePageLimit || page.cutoff < 0 ||
		page.upper != fmt.Sprintf("%019d#~", page.cutoff) || after <= page.after || after >= page.upper {
		return dueCheckpoint{}, errDuePlan
	}
	t, m, ok := strings.Cut(after, "#")
	ns, timeErr := strconv.ParseInt(t, 10, 64)
	id, idErr := message.ParseID(m)
	if !ok || len(t) != dueTimeWidth || timeErr != nil || ns < 0 || t != fmt.Sprintf("%019d", ns) ||
		idErr != nil || protectedDueLane(r.route, id, r.audienceBound) != page.lane.shard {
		return dueCheckpoint{}, errDuePlan
	}
	mac := dueMAC(r.key, "nexvox-protected-world-due-cursor-v1", r.table, partition, page.upper,
		strconv.FormatUint(page.epoch, 10), strconv.Itoa(page.limit), after)
	return dueCheckpoint{after, mac}, nil
}

// dispatch admits a single witnessed candidate through the existing publication scope.
// This adapter does not acquire an owner lease or advance any Streams checkpoint.
// dispatch 通过现有发布作用域接纳一个已观察候选。
// 此适配器既不获取所有者租约，也不推进任何数据流检查点。
func (r *protectedWorldDueReader) dispatch(ctx context.Context, a *ProtectedWorldAppender, wake ProtectedWorldWake,
	owner string, scope worldruntime.ProtectedDispatchScope,
) error {
	if r == nil || r.audienceBound || a == nil || !a.requireRouteGrant || a.messages == nil || a.messages.table != r.table ||
		ctx == nil || scope == nil || !validID(owner) || wake.Route != r.route || wake.MessageID.String() == "" ||
		wake.revision == 0 || wake.accepted == "" {
		return ErrInvalid
	}
	return scope(ctx, wake.Route, wake.MessageID, func(call context.Context, publish worldruntime.ProtectedPublication) error {
		return a.dispatchWake(call, wake, owner, publish, nil)
	})
}

// dispatchAudience carries the persisted viewer revision through the claim and scoped publisher.
// dispatchAudience 在认领及限域发布的全流程中传递持久化的接收方版本。
func (r *protectedWorldDueReader) dispatchAudience(ctx context.Context, a *ProtectedWorldAppender, wake ProtectedWorldWake,
	owner string, scope worldruntime.ProtectedAudienceDispatchScope, permit protectedClaimPermit,
) error {
	if r == nil || !r.audienceBound || a == nil || !a.requireAudienceGrant || a.messages == nil || a.messages.table != r.table ||
		ctx == nil || scope == nil || !validID(owner) || wake.Route != r.route || wake.MessageID.String() == "" ||
		wake.revision == 0 || wake.audienceRevision == 0 || wake.accepted == "" {
		return ErrInvalid
	}
	return scope(ctx, wake.Route, wake.audienceRevision, wake.MessageID, func(call context.Context, publish worldruntime.ProtectedAudiencePublication) error {
		if publish == nil {
			return ErrInvalid
		}
		claim, err := a.claim(call, wake.Route, wake.MessageID, owner, "pending", permit, &wake)
		if errors.Is(err, ErrNotClaimable) {
			claim, err = a.claim(call, wake.Route, wake.MessageID, owner, "claimed", permit, &wake)
		}
		if err == nil {
			err = a.PublishClaim(call, claim, func(pctx context.Context, intent ProtectedWorldIntent) error {
				return publish(pctx, intent.Route, intent.AudienceRevision, intent.Envelope)
			})
		}
		return a.confirmDispatch(call, wake, err)
	})
}

package valkey

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"strconv"
	"sync"
	"time"

	upstream "github.com/centrifugal/centrifuge"
	"github.com/redis/rueidis"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	eventActivityQueue = 64
	markEventActivity  = `
local now = tonumber(redis.call("TIME")[1])
local old = redis.call("GET", KEYS[1])
if old then
  local prior = tonumber(old)
  if not prior or now < prior then return -1 end
  if now - prior < 15 then return 0 end
end
redis.call("SET", KEYS[1], tostring(now), "EX", 90)
return 1`
	readEventActivity = `
local now = tonumber(redis.call("TIME")[1])
local result = {}
for i, key in ipairs(KEYS) do
  local old = redis.call("GET", key)
  if not old then
    result[i] = 0
  else
    local prior = tonumber(old)
    if not prior or now < prior then return redis.error_reply("activity time unavailable") end
    result[i] = (now - prior < 90) and 1 or 0
  end
end
return result`
)

type eventActivityMark struct {
	key   string
	until time.Time
}

// EventActivity owns a bounded shared Valkey observer for recent accepted event chat.
// EventActivity 为近期已接收的活动聊天管理有界共享 Valkey 观测器。
type EventActivity struct {
	client rueidis.Client
	scope  channel.ChannelScope
	prefix string
	queue  chan eventActivityMark
	owner  context.Context
	stop   context.CancelFunc
	done   chan struct{}
	close  sync.Once
}

// NewEventActivity reuses the exclusively verified owned loopback broker endpoint and credentials.
// NewEventActivity 复用已通过独占核验的自有回环中间件端点及认证信息。
func (p *ProtectedLoopback) NewEventActivity(ctx context.Context, scope channel.ChannelScope) (*EventActivity, error) {
	if p == nil || ctx == nil || ctx.Err() != nil || !scope.Valid() || len(p.config.Endpoints) != 1 || p.config.AuthCredentials == nil {
		return nil, errInvalid
	}
	cfg := p.config
	addr, err := net.ResolveTCPAddr("tcp", cfg.Endpoints[0])
	if err != nil {
		return nil, errInvalid
	}
	auth, err := cfg.AuthCredentials(upstream.RedisAuthCredentialsContext{Address: addr})
	if err != nil || auth.Username == "" || auth.Password == "" || !auth.RefreshAfter.IsZero() {
		return nil, errInvalid
	}
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: append([]string{}, cfg.Endpoints...), TLSConfig: cfg.TLS.Clone(), Username: auth.Username, Password: auth.Password,
		ForceSingleClient: true, DisableCache: true, DisableRetry: true,
		Dialer: net.Dialer{Timeout: fallback(cfg.ConnectTimeout, time.Second)},
	})
	if err != nil {
		return nil, errConnect
	}
	owner, stop := context.WithCancel(ctx)
	probe, end := context.WithTimeout(owner, time.Second)
	pingErr := client.Do(probe, client.B().Ping().Build()).Error()
	end()
	if pingErr != nil || owner.Err() != nil {
		stop()
		client.Close()
		return nil, errConnect
	}
	activity := &EventActivity{client: client, scope: scope, prefix: cfg.Namespace + ":event-activity:",
		queue: make(chan eventActivityMark, eventActivityQueue), owner: owner, stop: stop, done: make(chan struct{})}
	go activity.run()
	return activity, nil
}

func (a *EventActivity) key(route channel.RoutingKey, subject identity.RosterStatusSubject, now time.Time) (string, bool) {
	if a == nil || route.Kind() != channel.KindEvent || route.Scope() != a.scope || a.owner.Err() != nil ||
		subject.Actor.Tenant != a.scope.Tenant() || subject.Actor.World != a.scope.World() ||
		subject.Actor.Account.String() == "" || subject.Actor.Character.String() == "" || subject.Actor.Generation == 0 || subject.Actor.Revision == 0 ||
		!subject.Version.ValidAt(route.Kind(), now) {
		return "", false
	}
	// Hash the exact authority coordinates instead of storing raw identity values in broker keys.
	// 对确切权威坐标进行散列，不在中间件键中存储原始身份值。
	payload := a.scope.Tenant().String() + "\x00" + a.scope.World().String() + "\x00" + route.ID().String() +
		"\x00" + subject.Actor.Account.String() + "\x00" + subject.Actor.Character.String() +
		"\x00" + strconv.FormatUint(uint64(subject.Actor.Generation), 10) + "\x00" + strconv.FormatUint(subject.Actor.Revision, 10) +
		"\x00" + strconv.FormatUint(subject.Version.Definition, 10) + "\x00" + strconv.FormatUint(subject.Version.Member, 10)
	h := sha256.Sum256([]byte(payload))
	return a.prefix + hex.EncodeToString(h[:]), true
}

// Mark queues a confirmed action without turning activity bookkeeping into a resend condition.
// Mark 排队记录已确认的动作，不将活动记录失败变成重发条件。
func (a *EventActivity) Mark(ctx context.Context, route channel.RoutingKey, who identity.RosterStatusSubject) error {
	if ctx == nil || ctx.Err() != nil {
		return errConnect
	}
	key, ok := a.key(route, who, time.Now())
	if !ok {
		return errInvalid
	}
	select {
	case a.queue <- eventActivityMark{key: key, until: who.Version.EventUntil}:
		return nil
	default:
		return errConnect
	}
}

func (a *EventActivity) run() {
	defer close(a.done)
	for {
		select {
		case <-a.owner.Done():
			return
		case item := <-a.queue:
			if !time.Now().Before(item.until) {
				continue
			}
			ctx, stop := context.WithTimeout(a.owner, 150*time.Millisecond)
			a.client.Do(ctx, a.client.B().Eval().Script(markEventActivity).Numkeys(1).Key(item.key).Build())
			stop()
		}
	}
}

// Recent samples at most one authorized batch and returns no raw timestamps.
// Recent 最多观测一个获准批次，不返回原始时间戳。
func (a *EventActivity) Recent(ctx context.Context, route channel.RoutingKey, subjects []identity.RosterStatusSubject) (map[identity.UserID]bool, error) {
	if ctx == nil || ctx.Err() != nil || a == nil || len(subjects) == 0 || len(subjects) > identity.MaxRosterStatusSubjects {
		return nil, errInvalid
	}
	keys := make([]string, 0, len(subjects))
	now := time.Now()
	for _, who := range subjects {
		key, ok := a.key(route, who, now)
		if !ok {
			return nil, errInvalid
		}
		keys = append(keys, key)
	}
	flags, err := a.client.Do(ctx, a.client.B().EvalRo().Script(readEventActivity).Numkeys(int64(len(keys))).Key(keys...).Build()).AsIntSlice()
	if err != nil || len(flags) != len(keys) || ctx.Err() != nil {
		return nil, errConnect
	}
	result := make(map[identity.UserID]bool, len(keys))
	for i, flag := range flags {
		if flag != 0 && flag != 1 {
			return nil, errConnect
		}
		result[subjects[i].Actor.Account] = flag == 1
	}
	return result, nil
}

// Close stops best-effort observations and releases the owned Valkey client.
// Close 停止尽力而为的活动观测，并释放自有 Valkey 客户端。
func (a *EventActivity) Close() {
	if a != nil {
		a.close.Do(func() {
			a.stop()
			<-a.done
			a.client.Close()
		})
	}
}

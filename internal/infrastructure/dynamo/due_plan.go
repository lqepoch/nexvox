package dynamo

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	maxDueTenants = 64
	maxDueShards  = 16
	maxDueBatch   = 4
	duePageLimit  = 64
	dueTimeWidth  = 19
	dueMaxNanos   = int64(1<<63 - 1)
)

var errDuePlan = errors.New("invalid due schedule plan")

type dueConfig struct {
	tenant  channel.TenantID
	version uint32
	shards  uint8
}

type dueLane struct {
	config dueConfig
	shard  uint8
}

type duePlanner struct {
	key   [32]byte
	lanes []dueLane
}

type duePage struct {
	lane                    dueLane
	partition, upper, after string
	cutoff                  int64
	epoch                   uint64
	limit                   int
}

type dueCheckpoint struct {
	after string
	mac   [32]byte
}

// newDuePlanner accepts a trusted configuration. ADR-0016 uses versioned
// shards, not day buckets. Each tenant may have at most two adjacent versions.
// newDuePlanner 接收可信配置。ADR-0016 使用有版本的分片，不使用日期桶。
// 每个租户最多配置两个相邻版本。
func newDuePlanner(key [32]byte, configs []dueConfig) (*duePlanner, error) {
	if key == ([32]byte{}) || len(configs) == 0 || len(configs) > 2*maxDueTenants {
		return nil, errDuePlan
	}
	var tenants []channel.TenantID
	byTenant := make(map[channel.TenantID][]dueConfig)
	for _, c := range configs {
		if c.tenant.String() == "" || c.version == 0 || c.shards == 0 || c.shards > maxDueShards {
			return nil, errDuePlan
		}
		prev := byTenant[c.tenant]
		switch len(prev) {
		case 0:
			tenants = append(tenants, c.tenant)
		case 1:
			a, b := prev[0].version, c.version
			if a > b {
				a, b = b, a
			}
			if b-a != 1 {
				return nil, errDuePlan
			}
		default:
			return nil, errDuePlan
		}
		byTenant[c.tenant] = append(prev, c)
	}
	if len(tenants) > maxDueTenants {
		return nil, errDuePlan
	}
	p := &duePlanner{key: key}
	// Interleave tenant lanes at every depth instead of walking one tenant's shards first.
	// 分层交替处理各租户的分片，而不是先遍历单个租户的全部分片。
	for depth := 0; depth < 2*maxDueShards; depth++ {
		for _, t := range tenants {
			offset := depth
			for _, c := range byTenant[t] {
				if offset < int(c.shards) {
					p.lanes = append(p.lanes, dueLane{c, uint8(offset)})
					break
				}
				offset -= int(c.shards)
			}
		}
	}
	return p, nil
}

// turn advances a bounded batch and never repeats a lane within that batch.
// turn 按上限推进批次，同一批次内不重复分片。
func (p *duePlanner) turn(cursor, limit int) ([]dueLane, int, error) {
	if p == nil || cursor < 0 || cursor >= len(p.lanes) || limit <= 0 || limit > maxDueBatch {
		return nil, 0, errDuePlan
	}
	out := make([]dueLane, 0, min(limit, len(p.lanes)))
	for range cap(out) {
		out = append(out, p.lanes[cursor])
		cursor = (cursor + 1) % len(p.lanes)
	}
	return out, cursor, nil
}

func (p *duePlanner) includes(l dueLane) bool {
	for _, known := range p.lanes {
		if known == l {
			return true
		}
	}
	return false
}

func dueNanos(at time.Time) (int64, error) {
	s, n := at.Unix(), int64(at.Nanosecond())
	if s < 0 || s > dueMaxNanos/int64(time.Second) ||
		(s == dueMaxNanos/int64(time.Second) && n > dueMaxNanos%int64(time.Second)) {
		return 0, errDuePlan
	}
	return s*int64(time.Second) + n, nil
}

func duePK(l dueLane) string {
	return fmt.Sprintf("TENANT#%s#DUE#%d#%02d", l.config.tenant.String(), l.config.version, l.shard)
}

func (p *duePlanner) mac(parts ...string) [32]byte {
	return dueMAC(p.key, parts...)
}

func dueMAC(key [32]byte, parts ...string) [32]byte {
	h := hmac.New(sha256.New, key[:])
	var prefix [8]byte
	for _, part := range parts {
		binary.BigEndian.PutUint64(prefix[:], uint64(len(part)))
		_, _ = h.Write(prefix[:])
		_, _ = h.Write([]byte(part))
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func (p *duePlanner) shard(c dueConfig, id message.ID) uint8 {
	digest := p.mac("nexvox-due-shard-v1", c.tenant.String(), strconv.FormatUint(uint64(c.version), 10), id.String())
	return uint8(binary.BigEndian.Uint64(digest[:8]) % uint64(c.shards))
}

// markerKey uses the committed retry-due or lease-expiry time, never the scan clock.
// markerKey 使用已提交的重试到期时间或租约到期时间，而不是查询时钟。
func (p *duePlanner) markerKey(c dueConfig, id message.ID, committed time.Time) (dueLane, string, error) {
	if p == nil || id.String() == "" || !p.includes(dueLane{c, 0}) {
		return dueLane{}, "", errDuePlan
	}
	ns, err := dueNanos(committed)
	if err != nil {
		return dueLane{}, "", err
	}
	return dueLane{c, p.shard(c, id)}, fmt.Sprintf("%019d#%s", ns, id.String()), nil
}

func (p *duePlanner) page(l dueLane, cutoff time.Time, epoch uint64) (duePage, error) {
	ns, err := dueNanos(cutoff)
	if p == nil || err != nil || epoch == 0 || !p.includes(l) {
		return duePage{}, errDuePlan
	}
	// '~' sorts after every canonical ID byte for an inclusive nanosecond cutoff.
	// '~' 排在合法标识字符之后，使截止纳秒本身包含在查询范围内。
	return duePage{lane: l, partition: duePK(l), upper: fmt.Sprintf("%019d#~", ns), cutoff: ns, epoch: epoch, limit: duePageLimit}, nil
}

func (p *duePlanner) seal(page duePage, partition, after string) (dueCheckpoint, error) {
	if p == nil || !p.includes(page.lane) || page.partition != duePK(page.lane) || page.partition != partition ||
		page.epoch == 0 || page.cutoff < 0 || page.upper != fmt.Sprintf("%019d#~", page.cutoff) ||
		page.limit != duePageLimit || len(after) <= dueTimeWidth+1 || len(after) > dueTimeWidth+1+message.MaxIDBytes ||
		after[dueTimeWidth] != '#' || strings.Compare(after, page.upper) >= 0 || after <= page.after {
		return dueCheckpoint{}, errDuePlan
	}
	tick, err := strconv.ParseInt(after[:dueTimeWidth], 10, 64)
	id, idErr := message.ParseID(after[dueTimeWidth+1:])
	if err != nil || tick < 0 || fmt.Sprintf("%019d", tick) != after[:dueTimeWidth] || idErr != nil ||
		p.shard(page.lane.config, id) != page.lane.shard {
		return dueCheckpoint{}, errDuePlan
	}
	sum := p.mac("nexvox-due-checkpoint-v1", partition, page.upper, strconv.FormatUint(page.epoch, 10),
		strconv.Itoa(page.limit), strconv.Itoa(int(page.lane.config.shards)), after)
	return dueCheckpoint{after, sum}, nil
}

// resume validates scope and authentication. Callers own checkpoint lifetime
// and durable storage; a failed token must restart the sweep, not skip ahead.
// resume 校验作用域和认证。调用者管理检查点寿命和存储；
// 令牌无效时必须重启本轮查询，而不是跳过后续数据。
func (p *duePlanner) resume(page duePage, c dueCheckpoint) (duePage, error) {
	expected, err := p.seal(page, page.partition, c.after)
	if err != nil || !hmac.Equal(c.mac[:], expected.mac[:]) {
		return duePage{}, errDuePlan
	}
	page.after = c.after
	return page, nil
}

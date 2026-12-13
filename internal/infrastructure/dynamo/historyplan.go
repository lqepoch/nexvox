package dynamo

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ErrHistoryPlan indicates an invalid shared-route layout, key, or bounded window.
// ErrHistoryPlan 表示共享路由布局、键或有界窗口无效。
var ErrHistoryPlan = errors.New("invalid bounded DynamoDB history plan")

const (
	historyUTCDate   = "20060102"
	historyUTCTime   = "2006-01-02T15:04:05.000000000Z"
	historyDateSpan  = 24 * time.Hour
	historyMaxWindow = 7 * historyDateSpan
	historyMaxDays   = 8
	historyMaxPage   = 50
	historyMaxPK     = 512
	historyMaxSK     = 256
)

// HistoryLayout is the already-authorized shared route's immutable key layout for this epoch.
// HistoryLayout 表示当前已授权共享路由在该代次内不可变的键布局。
// Planning does not establish eligibility, authority, or a storage connection.
// 规划不确立资格或权限，也不建立存储连接。
type HistoryLayout struct {
	Route  channel.WorldChannelKey
	Epoch  uint32
	Shards uint8
	// AudienceRevision isolates protected pointer rows from the ordinary history namespace.
	// AudienceRevision 将受保护指针记录与普通历史命名空间隔离。
	AudienceRevision uint64
}

// HistoryWindow is a frozen inclusive UTC time range, supplied by the trusted caller.
// HistoryWindow 是可信调用方提供并冻结的 UTC 闭时间范围。
type HistoryWindow struct {
	From    time.Time
	Through time.Time
}

// HistoryAnchor is the exclusive descending (accepted time, ID) boundary, or the zero first-page marker.
// HistoryAnchor 是按接收时刻和标识降序的排他锚点；零值表示首页。
type HistoryAnchor struct {
	AcceptedAt time.Time
	ID         message.ID
}

// HistoryIndexKey holds an exact base-table pointer key, not a provider cursor.
// HistoryIndexKey 保存确切的基础表指针键，不是服务商游标。
type HistoryIndexKey struct {
	PartitionKey string
	SortKey      string
}

// HistoryPartitionPlan describes a strongly consistent descending base Query with inclusive SK bounds.
// HistoryPartitionPlan 描述采用包含式排序键边界、强一致降序的基础表查询。
// A caller drops DropSortKey only from this partition and does not expose these keys to clients.
// 调用方仅从本分区丢弃 DropSortKey，不将这些键公开给客户端。
type HistoryPartitionPlan struct {
	PartitionKey   string
	LowerSortKey   string
	UpperSortKey   string
	DropSortKey    string
	Limit          int
	ConsistentRead bool
	Descending     bool
}

// HistoryBucketPlan groups a UTC day's partition queries in ascending shard order.
// HistoryBucketPlan 按分片升序组织一个 UTC 日期的分区查询。
type HistoryBucketPlan struct {
	Day        string
	Partitions []HistoryPartitionPlan
}

// Key calculates an eligible message's deterministic history pointer without performing a write.
// Key 计算合格消息的确定性历史指针，不执行写入。
func (l HistoryLayout) Key(acceptedAt time.Time, id message.ID) (HistoryIndexKey, error) {
	at, ok := normalizeHistoryTime(acceptedAt)
	if !l.valid() || !ok || id.String() == "" {
		return HistoryIndexKey{}, ErrHistoryPlan
	}
	key := HistoryIndexKey{PartitionKey: l.partition(at.Format(historyUTCDate), l.shard(id)),
		SortKey: historySortPrefix(at) + id.String()}
	if len(key.PartitionKey) > historyMaxPK || len(key.SortKey) > historyMaxSK {
		return HistoryIndexKey{}, ErrHistoryPlan
	}
	return key, nil
}

// Plan produces at most eight newest-first UTC buckets and 64 exact queries for pageSize+1 lookahead.
// Plan 为页大小加一的预读生成至多八个按日期倒序的 UTC 桶及 64 个确切查询。
// DropSortKey receives one extra candidate only on the anchor's actual shard.
// 仅在锚点所在分片为丢弃锚点额外预留一个候选项。
func (l HistoryLayout) Plan(window HistoryWindow, anchor HistoryAnchor, pageSize uint32) ([]HistoryBucketPlan, error) {
	from, fromOK := normalizeHistoryTime(window.From)
	through, throughOK := normalizeHistoryTime(window.Through)
	if !l.valid() || !fromOK || !throughOK || through.Before(from) || through.Sub(from) > historyMaxWindow ||
		pageSize == 0 || pageSize > historyMaxPage {
		return nil, ErrHistoryPlan
	}
	anchorID := anchor.ID.String()
	if (anchorID == "") != anchor.AcceptedAt.IsZero() {
		return nil, ErrHistoryPlan
	}
	latest, anchorKey := through, ""
	var anchorShard uint8
	if anchorID != "" {
		at, ok := normalizeHistoryTime(anchor.AcceptedAt)
		if !ok || at.Before(from) || at.After(through) {
			return nil, ErrHistoryPlan
		}
		latest, anchorKey, anchorShard = at, historySortPrefix(at)+anchorID, l.shard(anchor.ID)
	}

	firstDay, lastDay := historyDay(from), historyDay(latest)
	buckets := make([]HistoryBucketPlan, 0, historyMaxDays)
	for day := lastDay; ; day = day.Add(-historyDateSpan) {
		if len(buckets) >= historyMaxDays {
			return nil, ErrHistoryPlan
		}
		dayID := day.Format(historyUTCDate)
		lower, upper := day, day.Add(historyDateSpan-time.Nanosecond)
		if from.After(lower) {
			lower = from
		}
		if latest.Before(upper) {
			upper = latest
		}
		lowerKey, upperKey := historySortPrefix(lower), historySortPrefix(upper)+"~"
		hasAnchor := anchorKey != "" && day.Equal(lastDay)
		if hasAnchor {
			upperKey = anchorKey
		}
		if lowerKey > upperKey || len(lowerKey) > historyMaxSK || len(upperKey) > historyMaxSK {
			return nil, ErrHistoryPlan
		}
		bucket := HistoryBucketPlan{Day: dayID, Partitions: make([]HistoryPartitionPlan, 0, l.Shards)}
		for shard := uint8(0); shard < l.Shards; shard++ {
			p := HistoryPartitionPlan{PartitionKey: l.partition(dayID, shard),
				LowerSortKey: lowerKey, UpperSortKey: upperKey, Limit: int(pageSize) + 1,
				ConsistentRead: true, Descending: true}
			if len(p.PartitionKey) > historyMaxPK {
				return nil, ErrHistoryPlan
			}
			if hasAnchor && shard == anchorShard {
				p.DropSortKey = anchorKey
				p.Limit++
			}
			bucket.Partitions = append(bucket.Partitions, p)
		}
		buckets = append(buckets, bucket)
		if day.Equal(firstDay) {
			return buckets, nil
		}
	}
}

func (l HistoryLayout) valid() bool {
	return l.Route.Valid() && l.Epoch != 0 && (l.Shards == 1 || l.Shards == 4 || l.Shards == 8)
}

func (l HistoryLayout) partition(day string, shard uint8) string {
	if l.AudienceRevision != 0 {
		return fmt.Sprintf("TENANT#%s#PROTECTED-HISTORY#V%010d#AUDIENCE#%020d#WORLD#%s#CHANNEL#%s#DAY#%s#SHARD#%02d",
			l.Route.Tenant().String(), l.Epoch, l.AudienceRevision, l.Route.World().String(), l.Route.Channel().String(), day, shard)
	}
	return fmt.Sprintf("TENANT#%s#HISTORY#V%010d#WORLD#%s#CHANNEL#%s#DAY#%s#SHARD#%02d",
		l.Route.Tenant().String(), l.Epoch, l.Route.World().String(), l.Route.Channel().String(), day, shard)
}

func (l HistoryLayout) shard(id message.ID) uint8 {
	sum := sha256.Sum256([]byte(id.String()))
	return uint8(binary.BigEndian.Uint64(sum[:8]) % uint64(l.Shards))
}

func normalizeHistoryTime(at time.Time) (time.Time, bool) {
	at = at.UTC()
	return at, !at.IsZero() && at.Year() >= 1 && at.Year() <= 9999
}

func historyDay(at time.Time) time.Time {
	year, month, day := at.Date()
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}

func historySortPrefix(at time.Time) string { return "AT#" + at.Format(historyUTCTime) + "#ID#" }

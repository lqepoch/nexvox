package centrifuge

import (
	"context"
	"errors"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// AuthorizeTradeHistory returns a recheck bound to this exact policy observation.
// AuthorizeTradeHistory 返回绑定到本次确切策略观测的复核函数。
type AuthorizeTradeHistory func(context.Context, Subject, channel.RoutingKey) (func(context.Context) error, error)

// TradeHistoryConfig enables bounded history on one exact locally owned Trade route.
// TradeHistoryConfig 仅在一条确切且自有的本地交易路由上启用有界历史。
type TradeHistoryConfig struct {
	Route     channel.RoutingKey
	Size      int
	TTL       time.Duration
	Authorize AuthorizeTradeHistory
}

const (
	maxTradeHistorySize = 32
	maxTradeHistoryTTL  = time.Minute
)

func validateTradeHistory(cfg Config) error {
	h := cfg.TradeHistory
	if h == nil {
		return nil
	}
	if cfg.ProtectedWorld != nil || cfg.AttachBroker != nil || cfg.TypedSubscriptions[channel.KindTrade] == nil ||
		!h.Route.Valid() || h.Route.Kind() != channel.KindTrade || h.Size <= 0 || h.Size > maxTradeHistorySize ||
		h.TTL < time.Second || h.TTL > maxTradeHistoryTTL || h.TTL%time.Second != 0 || h.Authorize == nil {
		return errors.New("centrifuge: Trade history requires exact owned local configuration")
	}
	return nil
}

type tradeHistoryReader func(string, upstream.HistoryFilter) (upstream.HistoryResult, error)

func readTradeHistory(ctx context.Context, cfg TradeHistoryConfig, subject Subject, event upstream.HistoryEvent, budget *operationBucket, read tradeHistoryReader) (upstream.HistoryReply, error) {
	key, err := parseTypedTopic(event.Channel)
	if err != nil || key != cfg.Route || key.Scope().Tenant().String() != subject.TenantID ||
		event.Filter.Since != nil || event.Filter.Reverse || event.Filter.Limit < 0 || event.Filter.Limit > cfg.Size ||
		!tradeHistoryCurrent(ctx, subject) {
		return upstream.HistoryReply{}, upstream.ErrorPermissionDenied
	}
	recheck, err := cfg.Authorize(ctx, subject, key)
	if err != nil || recheck == nil || !tradeHistoryCurrent(ctx, subject) {
		return upstream.HistoryReply{}, upstream.ErrorPermissionDenied
	}
	if budget != nil {
		allowed := budget.take(time.Now)
		if !tradeHistoryCurrent(ctx, subject) {
			return upstream.HistoryReply{}, upstream.ErrorPermissionDenied
		}
		if !allowed {
			return upstream.HistoryReply{}, upstream.ErrorTooManyRequests
		}
	}
	result, err := read(event.Channel, event.Filter)
	valid := err == nil && len(result.Publications) <= event.Filter.Limit
	if valid {
		// Broker TTL ages inactive streams, not each publication.
		// 代理 TTL 只清理闲置流，并不单独限制每条消息。
		result, valid = filterTradeHistoryAge(result, time.Now(), cfg.TTL)
	}
	if !tradeHistoryCurrent(ctx, subject) || recheck(ctx) != nil || !tradeHistoryCurrent(ctx, subject) {
		return upstream.HistoryReply{}, upstream.ErrorPermissionDenied
	}
	if !valid {
		return upstream.HistoryReply{}, upstream.ErrorInternal
	}
	// A nil Result would make upstream perform its own unguarded fallback read.
	// Result 为空指针会触发上游自行执行未受护栏约束的回退读取。
	return upstream.HistoryReply{Result: &result}, nil
}

func tradeHistoryCurrent(ctx context.Context, subject Subject) bool {
	deadline, bounded := ctx.Deadline()
	now := time.Now()
	return bounded && ctx.Err() == nil && now.Before(deadline) && validSubject(subject, now)
}

func filterTradeHistoryAge(result upstream.HistoryResult, now time.Time, ttl time.Duration) (upstream.HistoryResult, bool) {
	if len(result.Publications) == 0 {
		return result, true
	}
	fresh := make([]*upstream.Publication, 0, len(result.Publications))
	cutoff := now.Add(-ttl)
	for _, item := range result.Publications {
		if item == nil || item.Time <= 0 {
			return upstream.HistoryResult{}, false
		}
		published := time.UnixMilli(item.Time)
		if published.After(now) {
			return upstream.HistoryResult{}, false
		}
		if published.After(cutoff) {
			fresh = append(fresh, item)
		}
	}
	result.Publications = fresh
	return result, true
}

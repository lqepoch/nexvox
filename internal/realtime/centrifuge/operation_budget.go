package centrifuge

import (
	"sync"
	"time"

	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// OperationLimit is one connection-local, initially full continuous token bucket.
// OperationLimit 是初始为满的单连接连续令牌桶。
type OperationLimit struct {
	Rate     int
	Interval time.Duration
}

// Valid bounds count and time before one bucket can be enabled.
// Valid 对启用前的计数与时间作有界校验。
func (l OperationLimit) Valid() bool {
	return l.Rate >= 1 && l.Rate <= 128 && l.Interval >= 100*time.Millisecond &&
		l.Interval <= time.Minute && l.Interval%time.Millisecond == 0
}

// OperationBudgetConfig deliberately covers only authorized native callback work.
// OperationBudgetConfig 仅限制已授权的原生回调工作。
type OperationBudgetConfig struct {
	Subscribe    OperationLimit
	TradeHistory OperationLimit
}

// Valid requires at least one explicitly enabled bounded operation.
// Valid 要求至少启用一种有界操作。
func (c OperationBudgetConfig) Valid() bool {
	return (c.Subscribe != OperationLimit{} || c.TradeHistory != OperationLimit{}) &&
		(c.Subscribe == OperationLimit{} || c.Subscribe.Valid()) &&
		(c.TradeHistory == OperationLimit{} || c.TradeHistory.Valid())
}

type operationBucket struct {
	mu     sync.Mutex
	limit  OperationLimit
	at     time.Time
	credit int64
}
type connectionOperationBudget struct {
	subscribe, history operationBucket
}

func newConnectionOperationBudget(c *OperationBudgetConfig) *connectionOperationBudget {
	if c == nil {
		return nil
	}
	return &connectionOperationBudget{subscribe: operationBucket{limit: c.Subscribe}, history: operationBucket{limit: c.TradeHistory}}
}

// take uses integer fractions of a token and never retains a user, route, or timer.
// take 使用整数令牌分量，不保留用户、路由或计时器。
func (b *operationBucket) take(clock func() time.Time) bool {
	if b == nil || b.limit.Rate == 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := clock()
	if now.IsZero() || now.Before(b.at) {
		return false
	}
	cost := b.limit.Interval.Nanoseconds()
	rate := int64(b.limit.Rate)
	capacity := rate * cost
	elapsed := now.Sub(b.at)
	switch {
	case b.at.IsZero(), elapsed >= b.limit.Interval:
		b.credit = capacity
	default:
		// For a validated bucket, elapsed * rate and credit are bounded.
		// 对经校验的令牌桶，补充量和余额均有界。
		b.credit = min(capacity, b.credit+elapsed.Nanoseconds()*rate)
	}
	b.at = now
	if b.credit < cost {
		return false
	}
	b.credit -= cost
	return true
}

func recordOperationBudget(recorder DiagnosticRecorder) {
	if recorder != nil {
		recorder.TryLog(logging.Event{Module: logging.Realtime, Code: logging.RequestRejected, Reason: logging.BudgetExceeded})
	}
}

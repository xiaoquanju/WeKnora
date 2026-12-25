package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/hibiken/asynq"
)

// ErrParseThrottled is returned for a parse task whose tenant already holds
// its share of this replica's parse workers. It is not a failure: the server's
// IsFailure hook keeps it from consuming the retry budget, and the retry delay
// hook schedules the task back shortly.
var ErrParseThrottled = errors.New("tenant parse concurrency limit reached, task deferred")

// parseFairnessTaskTypes are the long-running parse entry points. A single
// tenant's bulk upload used to occupy every core/shared worker for as long as
// its backlog lasted, so every other tenant's first document waited behind it.
var parseFairnessTaskTypes = map[string]struct{}{
	types.TypeDocumentProcess: {},
	types.TypeManualProcess:   {},
}

const (
	parseTenantLimitSettingKey = "asynq.parse_tenant_max_concurrency"
	parseTenantLimitEnv        = "WEKNORA_PARSE_TENANT_MAX_CONCURRENCY"

	parseDeferBase      = 3 * time.Second
	parseDeferMax       = 60 * time.Second
	parseDeferWindowLen = 30 * time.Second
)

// tenantParseLimiter caps how many parse tasks one tenant runs concurrently on
// this replica. It is per process on purpose: every replica owns its own
// worker slots, so a per-replica share is exactly "no tenant may take more
// than N of my slots", and it needs no lease that a crashed worker could leak.
// The cluster-wide cap therefore scales with the replica count, as capacity
// does.
type tenantParseLimiter struct {
	limit int

	mu          sync.Mutex
	inflight    map[uint64]int
	deferred    map[uint64]int
	windowStart time.Time
	now         func() time.Time
}

func newTenantParseLimiter(limit int) *tenantParseLimiter {
	return &tenantParseLimiter{
		limit:    limit,
		inflight: make(map[uint64]int),
		deferred: make(map[uint64]int),
		now:      time.Now,
	}
}

// enabled reports whether the limiter enforces anything.
func (l *tenantParseLimiter) enabled() bool { return l != nil && l.limit > 0 }

// acquire takes one slot for tenantID. force admits the task even over the
// limit; the slot is still counted so the tenant's later tasks see it.
func (l *tenantParseLimiter) acquire(tenantID uint64, force bool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !force && l.inflight[tenantID] >= l.limit {
		l.rollWindowLocked()
		l.deferred[tenantID]++
		return false
	}
	l.inflight[tenantID]++
	return true
}

func (l *tenantParseLimiter) release(tenantID uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inflight[tenantID] <= 1 {
		delete(l.inflight, tenantID)
		return
	}
	l.inflight[tenantID]--
}

func (l *tenantParseLimiter) rollWindowLocked() {
	now := l.now()
	if now.Sub(l.windowStart) > parseDeferWindowLen {
		l.windowStart = now
		clear(l.deferred)
	}
}

// deferDelay grows with how hard the tenant is pushing past its share. A deep
// backlog would otherwise cycle through Redis every few seconds, one bounce
// per queued task; spacing the bounces bounds that churn while a lightly
// over-limit tenant still gets its next slot quickly.
func (l *tenantParseLimiter) deferDelay(tenantID uint64) time.Duration {
	l.mu.Lock()
	l.rollWindowLocked()
	pressure := l.deferred[tenantID] / max(l.limit, 1)
	l.mu.Unlock()
	d := min(parseDeferBase+time.Duration(pressure)*time.Second, parseDeferMax)
	// Jitter spreads a burst so the deferred tasks do not return together.
	return d + time.Duration(rand.Int64N(int64(d/2)+1))
}

// parseTaskTenant extracts the tenant of a parse task, or 0 when the task is
// not a parse task or carries no tenant.
func parseTaskTenant(t *asynq.Task) uint64 {
	if t == nil {
		return 0
	}
	if _, ok := parseFairnessTaskTypes[t.Type()]; !ok {
		return 0
	}
	var probe struct {
		TenantID uint64 `json:"tenant_id"`
	}
	if err := json.Unmarshal(t.Payload(), &probe); err != nil {
		return 0
	}
	return probe.TenantID
}

// finalAsynqAttempt reports whether asynq would archive the task if this run
// returned an error: Retried >= MaxRetry is checked before IsFailure, so even
// a non-failure deferral would lose the task there.
func finalAsynqAttempt(ctx context.Context) bool {
	retried, ok := asynq.GetRetryCount(ctx)
	if !ok {
		return false
	}
	maxRetry, ok := asynq.GetMaxRetry(ctx)
	if !ok {
		return false
	}
	return retried >= maxRetry
}

// tenantParseFairnessMiddleware defers parse tasks of a tenant that already
// holds its share of this replica's parse workers. It must be installed
// outermost: a deferral is not an execution, so the dead-letter, tracing and
// span layers must never see it.
func tenantParseFairnessMiddleware(l *tenantParseLimiter) asynq.MiddlewareFunc {
	return func(next asynq.Handler) asynq.Handler {
		if !l.enabled() {
			return next
		}
		return asynq.HandlerFunc(func(ctx context.Context, t *asynq.Task) error {
			tenantID := parseTaskTenant(t)
			if tenantID == 0 {
				return next.ProcessTask(ctx, t)
			}
			final := finalAsynqAttempt(ctx)
			if !l.acquire(tenantID, final) {
				return fmt.Errorf("%w: tenant %d, limit %d", ErrParseThrottled, tenantID, l.limit)
			}
			defer l.release(tenantID)
			return next.ProcessTask(ctx, t)
		})
	}
}

// parseFairnessDelay is the retry delay for a throttled parse task.
func parseFairnessDelay(l *tenantParseLimiter, t *asynq.Task) time.Duration {
	if l == nil {
		return parseDeferBase
	}
	return l.deferDelay(parseTaskTenant(t))
}

// asynqIsFailure keeps throttle deferrals out of the retry budget.
func asynqIsFailure(err error) bool {
	return !errors.Is(err, ErrParseThrottled)
}

// resolveParseTenantLimit returns the per-tenant parse cap for this replica.
//
//   - unset / negative: automatic, every tenant may use the parse-capable
//     capacity (core + shared) minus a reserve of a quarter (at least one
//     slot), so another tenant's first document always finds a worker;
//   - 0: disabled;
//   - positive: explicit cap.
//
// The reserve costs a single-tenant deployment at most a quarter of its
// parse throughput during a burst; operators who host one tenant can set 0.
func resolveParseTenantLimit(svc interfaces.SystemSettingService) int {
	configured := int64(-1)
	if svc != nil {
		configured = svc.GetInt(context.Background(), parseTenantLimitSettingKey, parseTenantLimitEnv, -1)
	}
	if configured >= 0 {
		return int(configured)
	}
	allocation := resolveWorkerPoolConcurrency(svc)
	return autoParseTenantLimit(allocation.Core + allocation.Shared)
}

func autoParseTenantLimit(capacity int) int {
	if capacity <= 1 {
		return 1
	}
	return max(1, capacity-max(1, capacity/4))
}

// activeParseLimiter is the limiter RunAsynqServer installed. The retry
// delay hook is configured on servers built before the mux exists, so it
// reads the limiter through this pointer; nil falls back to the base delay.
var activeParseLimiter atomic.Pointer[tenantParseLimiter]

// installParseLimiter builds this replica's limiter and publishes it to the
// retry delay hook. Every asynq server shares one mux, so one instance covers
// all pools that can run a parse task.
func installParseLimiter(svc interfaces.SystemSettingService) *tenantParseLimiter {
	limit := resolveParseTenantLimit(svc)
	l := newTenantParseLimiter(limit)
	activeParseLimiter.Store(l)
	if limit > 0 {
		logger.Infof(context.Background(), "asynq parse fairness: per-tenant parse concurrency limit=%d", limit)
	} else {
		logger.Infof(context.Background(), "asynq parse fairness: disabled")
	}
	return l
}

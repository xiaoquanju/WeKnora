package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/hibiken/asynq"
)

func parseTask(t *testing.T, taskType string, tenantID uint64) *asynq.Task {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"tenant_id": tenantID, "knowledge_id": "k"})
	if err != nil {
		t.Fatal(err)
	}
	return asynq.NewTask(taskType, payload)
}

// TestParseFairness_CapsOneTenantAndLeavesOthersFree pins the isolation
// property: a tenant at its cap is deferred, while another tenant's parse
// task and non-parse tasks of the capped tenant still run immediately.
func TestParseFairness_CapsOneTenantAndLeavesOthersFree(t *testing.T) {
	l := newTenantParseLimiter(2)
	release := make(chan struct{})
	started := make(chan struct{}, 8)
	h := tenantParseFairnessMiddleware(l)(asynq.HandlerFunc(func(context.Context, *asynq.Task) error {
		started <- struct{}{}
		<-release
		return nil
	}))

	var wg sync.WaitGroup
	run := func(task *asynq.Task) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = h.ProcessTask(context.Background(), task)
		}()
	}
	run(parseTask(t, types.TypeDocumentProcess, 1))
	run(parseTask(t, types.TypeManualProcess, 1))
	<-started
	<-started

	err := h.ProcessTask(context.Background(), parseTask(t, types.TypeDocumentProcess, 1))
	if !errors.Is(err, ErrParseThrottled) {
		t.Fatalf("third parse task of tenant 1 must be deferred, got %v", err)
	}
	if asynqIsFailure(err) {
		t.Fatal("a deferral must not count against the retry budget")
	}

	run(parseTask(t, types.TypeDocumentProcess, 2))
	run(parseTask(t, types.TypeSummaryGeneration, 1))
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("another tenant's parse task or a non-parse task was blocked")
		}
	}
	close(release)
	wg.Wait()

	if n := len(l.inflight); n != 0 {
		t.Fatalf("every slot must be released, %d tenant(s) still hold slots", n)
	}
	// Once the slots are back, the tenant is admitted again.
	ok := tenantParseFairnessMiddleware(l)(asynq.HandlerFunc(func(context.Context, *asynq.Task) error {
		return nil
	})).ProcessTask(context.Background(), parseTask(t, types.TypeDocumentProcess, 1))
	if ok != nil {
		t.Fatalf("tenant 1 must be admitted after release, got %v", ok)
	}
}

func TestParseFairness_ForceAdmitsAndCounts(t *testing.T) {
	l := newTenantParseLimiter(1)
	if !l.acquire(7, false) {
		t.Fatal("first slot must be free")
	}
	if l.acquire(7, false) {
		t.Fatal("second slot must be refused at limit 1")
	}
	// A final asynq attempt is forced through: deferring it would archive it.
	if !l.acquire(7, true) {
		t.Fatal("forced acquire must succeed")
	}
	if l.inflight[7] != 2 {
		t.Fatalf("forced slot must be counted, got %d", l.inflight[7])
	}
	l.release(7)
	l.release(7)
	if _, held := l.inflight[7]; held {
		t.Fatal("tenant must hold no slot after releasing both")
	}
}

func TestParseFairness_DisabledAndUnscopedPassThrough(t *testing.T) {
	calls := 0
	next := asynq.HandlerFunc(func(context.Context, *asynq.Task) error { calls++; return nil })
	for _, l := range []*tenantParseLimiter{nil, newTenantParseLimiter(0)} {
		h := tenantParseFairnessMiddleware(l)(next)
		for i := 0; i < 3; i++ {
			if err := h.ProcessTask(context.Background(), parseTask(t, types.TypeDocumentProcess, 1)); err != nil {
				t.Fatalf("disabled limiter must not defer: %v", err)
			}
		}
	}
	// A payload without a tenant is never throttled.
	h := tenantParseFairnessMiddleware(newTenantParseLimiter(1))(next)
	for i := 0; i < 2; i++ {
		if err := h.ProcessTask(context.Background(), parseTask(t, types.TypeDocumentProcess, 0)); err != nil {
			t.Fatalf("tenant-less task must pass: %v", err)
		}
	}
	if calls != 8 {
		t.Fatalf("expected 8 executions, got %d", calls)
	}
}

func TestParseFairness_DeferDelayGrowsWithPressureAndIsBounded(t *testing.T) {
	l := newTenantParseLimiter(2)
	now := time.Unix(1_000_000, 0)
	l.now = func() time.Time { return now }
	l.acquire(1, false)
	l.acquire(1, false)

	low := l.deferDelay(1)
	if low < parseDeferBase || low > parseDeferBase*3/2+time.Nanosecond {
		t.Fatalf("idle delay out of range: %s", low)
	}
	for i := 0; i < 1000; i++ {
		l.acquire(1, false)
	}
	high := l.deferDelay(1)
	if high < parseDeferMax || high > parseDeferMax*3/2+time.Nanosecond {
		t.Fatalf("saturated delay must hit the cap, got %s", high)
	}
	// A new window forgets the pressure.
	now = now.Add(2 * parseDeferWindowLen)
	if d := l.deferDelay(1); d > parseDeferBase*3/2+time.Nanosecond {
		t.Fatalf("pressure must reset with the window, got %s", d)
	}

	throttled := fmt.Errorf("%w: tenant 1", ErrParseThrottled)
	activeParseLimiter.Store(l)
	defer activeParseLimiter.Store(nil)
	if d := asynqRetryDelayFunc(0, throttled, parseTask(t, types.TypeDocumentProcess, 1)); d > parseDeferMax*3/2 {
		t.Fatalf("retry delay hook must use the fairness delay, got %s", d)
	}
	if !asynqIsFailure(errors.New("boom")) {
		t.Fatal("ordinary errors still count as failures")
	}
}

func TestAutoParseTenantLimit(t *testing.T) {
	for capacity, want := range map[int]int{0: 1, 1: 1, 2: 1, 3: 2, 4: 3, 8: 6, 16: 12} {
		if got := autoParseTenantLimit(capacity); got != want {
			t.Errorf("capacity %d: want %d, got %d", capacity, want, got)
		}
	}
}

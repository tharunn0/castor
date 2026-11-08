package adminhttp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestCache(ttl time.Duration) (*Cache[int], *time.Time) {
	c := NewCache[int](ttl)
	now := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	c.now = func() time.Time { return now }
	return c, &now
}

func TestCache_HitWithinTTLAndExpiry(t *testing.T) {
	c, now := newTestCache(30 * time.Second)
	var calls atomic.Int32
	compute := func(context.Context) (int, error) { return int(calls.Add(1)), nil }
	ctx := context.Background()

	if v, cached, err := c.Get(ctx, false, compute); err != nil || cached || v != 1 {
		t.Fatalf("first Get = %d, %v, %v; want 1, fresh", v, cached, err)
	}
	*now = now.Add(29 * time.Second)
	if v, cached, err := c.Get(ctx, false, compute); err != nil || !cached || v != 1 {
		t.Fatalf("within TTL = %d, %v, %v; want cached 1", v, cached, err)
	}
	*now = now.Add(time.Second)
	if v, cached, err := c.Get(ctx, false, compute); err != nil || cached || v != 2 {
		t.Fatalf("at TTL = %d, %v, %v; want fresh 2", v, cached, err)
	}
}

func TestCache_RefreshBypassesAndUpdates(t *testing.T) {
	c, _ := newTestCache(time.Hour)
	var calls atomic.Int32
	compute := func(context.Context) (int, error) { return int(calls.Add(1)), nil }
	ctx := context.Background()

	_, _, _ = c.Get(ctx, false, compute)
	if v, cached, _ := c.Get(ctx, true, compute); cached || v != 2 {
		t.Fatalf("refresh = %d, cached %v; want fresh 2", v, cached)
	}
	if v, cached, _ := c.Get(ctx, false, compute); !cached || v != 2 {
		t.Fatalf("after refresh = %d, cached %v; want cached 2", v, cached)
	}
}

func TestCache_ConcurrentMissesComputeOnce(t *testing.T) {
	c := NewCache[int](time.Minute)
	var calls atomic.Int32
	release := make(chan struct{})
	compute := func(context.Context) (int, error) {
		calls.Add(1)
		<-release
		return 42, nil
	}

	const callers = 20
	var wg sync.WaitGroup
	results := make(chan int, callers)
	for range callers {
		wg.Go(func() {
			v, _, err := c.Get(context.Background(), false, compute)
			if err != nil {
				t.Errorf("Get: %v", err)
			}
			results <- v
		})
	}
	// Let every caller reach the in-flight computation before it finishes.
	deadline := time.Now().Add(2 * time.Second)
	for calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()
	close(results)

	if got := calls.Load(); got != 1 {
		t.Fatalf("compute ran %d times, want 1", got)
	}
	for v := range results {
		if v != 42 {
			t.Fatalf("result = %d, want 42", v)
		}
	}
}

func TestCache_ErrorNotCached(t *testing.T) {
	c, _ := newTestCache(time.Hour)
	boom := errors.New("scan failed")
	ctx := context.Background()

	if _, _, err := c.Get(ctx, false, func(context.Context) (int, error) { return 0, boom }); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if v, cached, err := c.Get(ctx, false, func(context.Context) (int, error) { return 7, nil }); err != nil || cached || v != 7 {
		t.Fatalf("after error = %d, %v, %v; want fresh 7", v, cached, err)
	}
}

func TestCache_CallerCancelDoesNotAbortSharedCompute(t *testing.T) {
	c := NewCache[int](time.Hour)
	release := make(chan struct{})
	var computeErr atomic.Value
	compute := func(ctx context.Context) (int, error) {
		<-release
		if err := ctx.Err(); err != nil {
			computeErr.Store(err)
		}
		return 5, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, err := c.Get(ctx, false, compute)
		done <- err
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller err = %v", err)
	}

	waiter := make(chan int, 1)
	go func() {
		v, _, _ := c.Get(context.Background(), false, compute)
		waiter <- v
	}()
	time.Sleep(10 * time.Millisecond)
	close(release)
	if v := <-waiter; v != 5 {
		t.Fatalf("waiter = %d, want 5", v)
	}
	if err := computeErr.Load(); err != nil {
		t.Fatalf("compute saw canceled context: %v", err)
	}
}

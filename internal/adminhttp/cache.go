package adminhttp

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

// Cache holds one expensive admin result for a TTL. Concurrent misses share a
// single computation; failed computations are not cached.
type Cache[T any] struct {
	ttl time.Duration
	now func() time.Time

	group singleflight.Group

	mu       sync.Mutex
	value    T
	storedAt time.Time
	has      bool
}

func NewCache[T any](ttl time.Duration) *Cache[T] {
	return &Cache[T]{ttl: ttl, now: time.Now}
}

// Get returns the cached value unless it is stale or refresh is set; cached
// reports whether the value came from the cache.
func (c *Cache[T]) Get(ctx context.Context, refresh bool, compute func(context.Context) (T, error)) (T, bool, error) {
	if !refresh {
		c.mu.Lock()
		if c.has && c.now().Sub(c.storedAt) < c.ttl {
			v := c.value
			c.mu.Unlock()
			return v, true, nil
		}
		c.mu.Unlock()
	}

	// Detached from the caller so one client disconnecting does not fail the
	// computation for everyone sharing it.
	computeCtx := context.WithoutCancel(ctx)
	ch := c.group.DoChan("", func() (any, error) {
		v, err := compute(computeCtx)
		if err != nil {
			return v, err
		}
		c.mu.Lock()
		c.value, c.storedAt, c.has = v, c.now(), true
		c.mu.Unlock()
		return v, nil
	})

	select {
	case <-ctx.Done():
		var zero T
		return zero, false, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			var zero T
			return zero, false, res.Err
		}
		return res.Val.(T), false, nil
	}
}

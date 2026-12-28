package ctxlock

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestAcquire(t *testing.T) {
	var mu sync.Mutex
	acquire := func(ctx context.Context) error { return Acquire(ctx, mu.TryLock, mu.Lock, mu.Unlock) }

	if err := acquire(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	if err := acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v while the lock is held, want deadline exceeded", err)
	}

	// The abandoned wait must hand the lock back, and a new one must get it.
	result := make(chan error, 1)
	go func() { result <- acquire(t.Context()) }()
	mu.Unlock()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	mu.Unlock()
}

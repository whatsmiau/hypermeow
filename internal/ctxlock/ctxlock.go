// Package ctxlock acquires sync locks without outliving a context.
package ctxlock

import "context"

// Acquire takes a lock, giving up with the context's error if it ends first.
// A free lock is taken even if the context is already done.
func Acquire(ctx context.Context, tryLock func() bool, lock, unlock func()) error {
	if tryLock() {
		return nil
	}
	acquired := make(chan struct{})
	go func() {
		lock()
		select {
		case acquired <- struct{}{}:
		case <-ctx.Done():
			unlock()
		}
	}()
	select {
	case <-acquired:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

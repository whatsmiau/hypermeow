package socket

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSendFrameWithWriteStatusReportsCancellationBeforeWrite(t *testing.T) {
	noiseSocket := &NoiseSocket{}
	noiseSocket.writeLock.Lock()

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan struct {
		writeStarted bool
		err          error
	}, 1)
	go func() {
		writeStarted, err := noiseSocket.SendFrameWithWriteStatus(ctx, nil)
		result <- struct {
			writeStarted bool
			err          error
		}{writeStarted, err}
	}()
	cancel()
	noiseSocket.writeLock.Unlock()

	got := <-result
	if got.writeStarted {
		t.Fatal("write goroutine started after context was canceled while waiting for the lock")
	}
	if !errors.Is(got.err, context.Canceled) {
		t.Fatalf("SendFrame error = %v, want context.Canceled", got.err)
	}
	if got.err.Error() != context.Canceled.Error() {
		t.Fatalf("SendFrame error text = %q, want %q", got.err.Error(), context.Canceled.Error())
	}
}

func TestSendFrameWithWriteStatusCancelsWhileAnotherWriteHoldsLock(t *testing.T) {
	noiseSocket := &NoiseSocket{}
	noiseSocket.writeLock.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		writeStarted, err := noiseSocket.SendFrameWithWriteStatus(ctx, nil)
		if writeStarted {
			err = errors.New("write started without the lock")
		}
		result <- err
	}()
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v, want deadline exceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("send waited for the write lock past its deadline")
	}
	noiseSocket.writeLock.Unlock()
	if noiseSocket.writeCounter != 0 {
		t.Fatal("a canceled send used a frame counter")
	}
}

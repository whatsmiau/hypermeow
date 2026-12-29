// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

func TestMessageRetryWaitSharesCallerDeadline(t *testing.T) {
	client := NewClient(&store.Device{}, nil)
	client.MessageRetryTimeout = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.retryFrame(ctx, "message send", "stable", nil, xmlStreamEndNode, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("retry must respect cancellation without an open socket: %v", err)
	}
	client.SetMessageRetryTimeout(10 * time.Millisecond)
	if _, err := client.retryFrame(context.Background(), "message send", "stable", nil, xmlStreamEndNode, 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("retry must stop if reconnection never succeeds: %v", err)
	}
}

func TestMessageRetryReusesFrameAndWaitsForOriginalID(t *testing.T) {
	client := NewClient(&store.Device{}, nil)
	const id = "same-message-id"
	frame := []byte("already-serialized-fixture")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	sends := 0
	ack := &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": id}}
	got, err := client.sendRetriedFrame(ctx, "message send", id, frame, func(_ context.Context, replay []byte) error {
		sends++
		if !bytes.Equal(frame, replay) {
			t.Fatal("retry changed the serialized message")
		}
		other := &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": "other-message"}}
		if client.receiveResponse(ctx, other) || !client.receiveResponse(ctx, ack) {
			t.Fatal("retry waiter is not bound to the original ID")
		}
		return nil
	}, 0)
	if err != nil || sends != 1 || got != ack {
		t.Fatalf("retry sends=%d, ack=%v, err=%v", sends, got, err)
	}
}

func TestRetryCancellationAllowsLateAckDispatcher(t *testing.T) {
	client := NewClient(&store.Device{}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	var taken chan<- *waBinary.Node
	const id = "late-ack"
	_, err := client.sendRetriedFrame(ctx, "message send", id, nil, func(context.Context, []byte) error {
		client.responseWaitersLock.Lock()
		taken = client.responseWaiters[id]
		delete(client.responseWaiters, id)
		client.responseWaitersLock.Unlock()
		cancel()
		return nil
	}, 0)
	if !errors.Is(err, context.Canceled) || taken == nil {
		t.Fatalf("retry wait should be canceled: %v", err)
	}
	// receiveResponse already took the mailbox, but was preempted before delivery.
	taken <- &waBinary.Node{Tag: "ack"}
}

func TestMessageRetryStopsOnAuthDisconnect(t *testing.T) {
	client := NewClient(&store.Device{}, nil)
	client.MessageRetryTimeout = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	auth := &waBinary.Node{Tag: "stream:error", Attrs: waBinary.Attrs{"code": "401"}}
	_, err := client.retryFrame(ctx, "message send", "stable", nil, auth, 0)
	var disconnected *DisconnectedError
	if !errors.As(err, &disconnected) || disconnected.Node != auth {
		t.Fatalf("auth failure should be returned before a retry: %v", err)
	}
}

func TestMessageRetryDeadlineWhileConnecting(t *testing.T) {
	client := NewClient(&store.Device{}, nil)
	client.MessageRetryTimeout = 5 * time.Millisecond
	client.socketLock.Lock()
	result := make(chan error, 1)
	go func() {
		_, err := client.retryFrame(context.Background(), "message send", "stable", nil, xmlStreamEndNode, 0)
		result <- err
	}()
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v, want deadline exceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("retry waited for the connection lock past its deadline")
	}
	client.socketLock.Unlock()
}

// The dispatcher takes the waiter out of the map before delivering, so a send can give up in between.
func TestLateAckAfterSendGivesUp(t *testing.T) {
	channel := types.NewJID("120363000000001", types.NewsletterServer)
	for name, want := range map[string]error{"timeout": ErrMessageTimedOut, "cancellation": context.Canceled} {
		t.Run(name, func(t *testing.T) {
			client := NewClient(&store.Device{ID: &types.JID{User: "123", Server: types.DefaultUserServer}}, nil)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			extra := SendRequestExtra{ID: "late", Timeout: -1}
			if name == "timeout" {
				extra.Timeout = 5 * time.Millisecond
			}
			var taken chan<- *waBinary.Node
			other := make(chan *waBinary.Node, 1)
			client.testSendHook = func([]byte) error {
				client.responseWaitersLock.Lock()
				taken = client.responseWaiters["late"]
				client.responseWaiters["late"] = other
				client.responseWaitersLock.Unlock()
				if name == "cancellation" {
					cancel()
				}
				return nil
			}
			if _, err := client.SendMessageWithDeliveryStatus(ctx, channel, &waE2E.Message{Conversation: new("post")}, extra); !errors.Is(err, want) || taken == nil {
				t.Fatalf("got %v, want %v", err, want)
			}
			taken <- &waBinary.Node{Tag: "ack"}
			if !client.receiveResponse(t.Context(), &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": "late"}}) || len(other) != 1 {
				t.Fatal("giving up removed another wait for the same ID")
			}
		})
	}
}

func TestLateIQResponseAfterCancel(t *testing.T) {
	client := NewClient(&store.Device{}, nil)
	waiter := client.waitResponse("iq")
	client.cancelResponse("iq", waiter)
	waiter <- &waBinary.Node{Tag: "iq"}
	if client.receiveResponse(t.Context(), &waBinary.Node{Tag: "iq", Attrs: waBinary.Attrs{"id": "iq"}}) {
		t.Fatal("the canceled wait is still registered")
	}
}

package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	waSocket "github.com/polymorfa/hypermeow/socket"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

func TestWrapMessageSendErrorTracksTransmissionPhase(t *testing.T) {
	cause := errors.New("failed to prepare encrypted payload")
	wrapped := wrapMessageSendError(cause, &sendMessagePhase{})
	if !errors.Is(wrapped, ErrMessageNotSent) {
		t.Fatal("pre-transmission error should be marked not sent")
	}
	if !errors.Is(wrapped, cause) {
		t.Fatal("wrapped error should preserve its cause")
	}
	if wrapped.Error() != cause.Error() {
		t.Fatalf("error text = %q, want %q", wrapped.Error(), cause.Error())
	}
	preSendCancellation := wrapMessageSendError(context.Canceled, &sendMessagePhase{})
	if !errors.Is(preSendCancellation, ErrMessageNotSent) || !errors.Is(preSendCancellation, context.Canceled) {
		t.Fatalf("pre-send cancellation was not marked not sent: %v", preSendCancellation)
	}

	phase := &sendMessagePhase{messageTransmissionAttempted: true}
	postSendFailure := wrapMessageSendError(cause, phase)
	if !errors.Is(postSendFailure, ErrMessageDeliveryUnknown) || !errors.Is(postSendFailure, cause) {
		t.Fatalf("post-transmission error was not marked unknown: %v", postSendFailure)
	}

	storeErr := &MessageStoreError{cause: cause}
	if got := wrapMessageSendError(storeErr, &sendMessagePhase{}); got != storeErr {
		t.Fatalf("specific store error was replaced: %v", got)
	}
	for _, sentinel := range []error{ErrNoSession, ErrNotConnected} {
		got := wrapMessageSendError(sentinel, &sendMessagePhase{})
		if !errors.Is(got, ErrMessageNotSent) || !errors.Is(got, sentinel) {
			t.Errorf("pre-transmission error %v was not marked not sent with its cause preserved: %v", sentinel, got)
		}
	}
	postSendDisconnect := wrapMessageSendError(ErrNotConnected, phase)
	if !errors.Is(postSendDisconnect, ErrMessageDeliveryUnknown) || !errors.Is(postSendDisconnect, ErrNotConnected) {
		t.Fatalf("post-send disconnect was not preserved as unknown: %v", postSendDisconnect)
	}

	for _, cause := range []error{waSocket.ErrFrameTooLarge, waSocket.ErrSocketClosed} {
		preWriteFailure := wrapMessageSendError(cause, &sendMessagePhase{messageTransmissionAttempted: true})
		if !errors.Is(preWriteFailure, ErrMessageNotSent) {
			t.Errorf("pre-write socket error %v was not marked not sent", cause)
		}
	}

	closedDuringRetry := wrapMessageSendError(waSocket.ErrSocketClosed, &sendMessagePhase{
		messageTransmissionAttempted: true,
		messageFrameWriteSucceeded:   true,
	})
	if !errors.Is(closedDuringRetry, ErrMessageDeliveryUnknown) {
		t.Fatalf("socket closed during retry was not marked unknown: %v", closedDuringRetry)
	}

	definitiveRejectionPhase := &sendMessagePhase{
		messageTransmissionAttempted: true,
		messageFrameWriteSucceeded:   true,
	}
	definitiveRejection := wrapMessageSendError(ErrServerReturnedError, definitiveRejectionPhase)
	if definitiveRejection != ErrServerReturnedError {
		t.Fatalf("definitive server rejection was changed: %v", definitiveRejection)
	}

	definitiveRejectionPhase.messageSentToRelay = true
	if got := wrapMessageSendError(ErrServerReturnedError, definitiveRejectionPhase); got != ErrServerReturnedError {
		t.Fatalf("error ack received through a relay was changed: %v", got)
	}

	retriedPhase := &sendMessagePhase{
		messageTransmissionAttempted: true,
		messageFrameWriteSucceeded:   true,
	}
	retriedCtx := context.WithValue(context.Background(), sendMessagePhaseContextKey{}, retriedPhase)
	markMessageRetryAfterUnconfirmedWrite(retriedCtx)
	retriedRejection := wrapMessageSendError(ErrServerReturnedError, retriedPhase)
	if !errors.Is(retriedRejection, ErrMessageDeliveryUnknown) || !errors.Is(retriedRejection, ErrServerReturnedError) {
		t.Fatalf("server rejection after an unconfirmed first write was not marked unknown: %v", retriedRejection)
	}
}

func TestSendMessageWithDeliveryStatusMarksPreSendErrors(t *testing.T) {
	client := &Client{Store: &store.Device{}}
	message := &waE2E.Message{}
	adJID := types.JID{User: "123", Server: types.DefaultUserServer, Device: 1}
	regularJID := types.NewJID("123", types.DefaultUserServer)

	_, err := client.SendMessageWithDeliveryStatus(context.Background(), adJID, message)
	if !errors.Is(err, ErrMessageNotSent) || !errors.Is(err, ErrRecipientADJID) {
		t.Fatalf("new API did not classify AD JID validation as not sent: %v", err)
	}
	if _, err = client.SendMessage(context.Background(), adJID, message); err != ErrRecipientADJID {
		t.Fatalf("legacy API changed AD JID validation error: %v", err)
	}

	_, err = client.SendMessageWithDeliveryStatus(context.Background(), regularJID, message)
	if !errors.Is(err, ErrMessageNotSent) || !errors.Is(err, ErrNotLoggedIn) {
		t.Fatalf("new API did not classify missing login as not sent: %v", err)
	}
	if _, err = client.SendMessage(context.Background(), regularJID, message); err != ErrNotLoggedIn {
		t.Fatalf("legacy API changed missing login error: %v", err)
	}

	var nilClient *Client
	_, err = nilClient.SendMessageWithDeliveryStatus(context.Background(), regularJID, message)
	if !errors.Is(err, ErrMessageNotSent) || !errors.Is(err, ErrClientIsNil) {
		t.Fatalf("new API did not classify nil client as not sent: %v", err)
	}
	if _, err = nilClient.SendMessage(context.Background(), regularJID, message); err != ErrClientIsNil {
		t.Fatalf("legacy API changed nil client error: %v", err)
	}
}

func TestMarkMessageTransmissionAttemptedOnlyForMessageNodes(t *testing.T) {
	phase := &sendMessagePhase{}
	ctx := context.WithValue(context.Background(), sendMessagePhaseContextKey{}, phase)

	markMessageTransmissionAttempted(ctx, "iq")
	if phase.messageTransmissionAttempted {
		t.Fatal("IQ query must not mark the message as transmitted")
	}

	markMessageTransmissionAttempted(ctx, "message")
	if !phase.messageTransmissionAttempted {
		t.Fatal("message node write should mark transmission attempted")
	}

	markMessageFrameWriteSucceeded(ctx, "iq")
	if phase.messageFrameWriteSucceeded {
		t.Fatal("IQ writes must not mark a message frame as written")
	}
	markMessageFrameWriteSucceeded(ctx, "message")
	if !phase.messageFrameWriteSucceeded {
		t.Fatal("successful message node write should be recorded")
	}
}

func TestShadowRelayDeliveryStatus(t *testing.T) {
	channel := types.NewJID("120363000000001", types.NewsletterServer)
	message := &waE2E.Message{Conversation: new("post")}
	send := func(ctx context.Context, relay *fakeShadowRelay) error {
		cli := newTestShadow(t, relay)
		cli.Store.ID = &types.JID{User: "123", Server: types.DefaultUserServer}
		_, err := cli.SendMessageWithDeliveryStatus(ctx, channel, message, SendRequestExtra{Timeout: 5 * time.Millisecond})
		return err
	}

	relay := &fakeShadowRelay{}
	err := send(t.Context(), relay)
	if relay.sentCount() != 1 || !errors.Is(err, ErrMessageTimedOut) || !errors.Is(err, ErrMessageDeliveryUnknown) || errors.Is(err, ErrMessageNotSent) {
		t.Fatalf("accepted by the relay without an ack: sends=%d err=%v", relay.sentCount(), err)
	}

	for _, relayErr := range []error{errors.New("relay failed"), waSocket.ErrSocketClosed, waSocket.ErrFrameTooLarge, ErrServerReturnedError} {
		err = send(t.Context(), &fakeShadowRelay{sendErr: relayErr})
		if !errors.Is(err, relayErr) || !errors.Is(err, ErrMessageDeliveryUnknown) || errors.Is(err, ErrMessageNotSent) {
			t.Fatalf("relay failure %q: %v", relayErr, err)
		}
	}

	for _, relayErr := range []error{&MessageNotSentError{}, fmt.Errorf("relay: %w", &MessageNotSentError{cause: ErrNotConnected}), &MessageStoreError{}} {
		err = send(t.Context(), &fakeShadowRelay{sendErr: relayErr})
		var status sendMessageDeliveryStatus
		if !errors.Is(err, ErrMessageDeliveryUnknown) || errors.Is(err, ErrMessageNotSent) || !errors.As(err, &status) || status.SendMessageDeliveryStatus() != "unknown" {
			t.Fatalf("typed relay failure %q: %v", relayErr, err)
		}
		if !strings.Contains(err.Error(), relayErr.Error()) {
			t.Fatalf("lost the relay error %q: %v", relayErr, err)
		}
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	relay = &fakeShadowRelay{}
	err = send(canceled, relay)
	if relay.sentCount() != 0 || !errors.Is(err, context.Canceled) || !errors.Is(err, ErrMessageNotSent) {
		t.Fatalf("canceled before the relay: sends=%d err=%v", relay.sentCount(), err)
	}
}

func TestSendMessageRefusedByPermissionsStoresNothing(t *testing.T) {
	ctx := t.Context()
	device := newSQLiteTestDevice(t)
	group := types.NewJID("120363000000001", types.GroupServer)
	own := device.ID.ToNonAD()
	secret := bytes.Repeat([]byte{7}, 32)
	send := func(id types.MessageID, admins ...types.JID) (*Client, error) {
		cli := NewClient(device, nil)
		cli.UseRetryMessageStore = true
		cli.groupCache = map[types.JID]*groupMetaCache{group: {ReadOnly: true, Members: []types.JID{own}, Admins: admins}}
		_, err := cli.SendMessageWithDeliveryStatus(ctx, group, &waE2E.Message{
			Conversation:       new("hi"),
			MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: secret},
		}, SendRequestExtra{ID: id, CheckPermissions: true})
		return cli, err
	}
	stored := func(cli *Client, id types.MessageID) [3]bool {
		recent := cli.getRecentMessage(group, id)
		_, payload, _ := device.EventBuffer.GetOutgoingEvent(ctx, group, types.EmptyJID, id)
		gotSecret, _, err := device.MsgSecrets.GetMessageSecret(ctx, group, own, id)
		if err != nil {
			t.Fatal(err)
		}
		return [3]bool{!recent.IsEmpty(), len(payload) > 0, gotSecret != nil}
	}

	cli, err := send("REFUSED")
	if !errors.Is(err, ErrNoPermissionInGroup) || !errors.Is(err, ErrMessageNotSent) {
		t.Fatalf("refusal: %v", err)
	}
	if got := stored(cli, "REFUSED"); got != [3]bool{} {
		t.Fatalf("refused message left in cache, retry store, secrets = %v", got)
	}
	// An admin passes the check and is stored; without a connection, the send stops later.
	cli, err = send("ALLOWED", own)
	if errors.Is(err, ErrNoPermissionInGroup) {
		t.Fatalf("admin refused: %v", err)
	}
	if got := stored(cli, "ALLOWED"); got != [3]bool{true, true, true} {
		t.Fatalf("allowed message in cache, retry store, secrets = %v", got)
	}
}

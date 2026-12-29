package whatsmeow

import (
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waMsgApplication"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// Receipts don't repeat the edit attribute, so the retry has to take it from the message.
func TestRetryKeepsEditAttribute(t *testing.T) {
	ctx := t.Context()
	device, peerDevice := newSQLiteTestDevice(t), newSQLiteTestDevice(t)
	device.LID = types.JID{User: "456", Device: 1, Server: types.HiddenUserServer}
	peer := types.JID{User: "789", Device: 1, Server: types.HiddenUserServer}
	chat, group := peer.ToNonAD(), testStatusGroup
	newClient := func() *Client {
		cli := NewClient(device, nil)
		cli.UseRetryMessageStore = true
		return cli
	}
	original := newClient()
	for _, jid := range []types.JID{peer, {User: "456", Device: 2, Server: types.HiddenUserServer}} {
		if _, _, err := original.encryptMessageForDevice(ctx, []byte("hi"), jid, signalTestBundle(t, peerDevice, uint32(jid.Device)), nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	text := func() *waE2E.Message { return &waE2E.Message{Conversation: new("hi")} }
	revoke := func() *waE2E.Message { return original.BuildRevoke(chat, types.EmptyJID, "OLD") }
	status := func() *waE2E.Message { return BuildGroupStatusRevoke(group, "OLD") }
	tests := []struct {
		name     string
		chat     types.JID
		message  *waE2E.Message
		ownRetry bool
		receipt  any
		edit     any
		hide     bool
		meta     waBinary.Attrs
	}{
		{name: "text", chat: chat, message: text()},
		{name: "group text", chat: group, message: text()},
		{name: "reaction", chat: chat, message: original.BuildReaction(chat, types.EmptyJID, "OLD", "x"), hide: true},
		{name: "vote", chat: group, message: &waE2E.Message{PollUpdateMessage: &waE2E.PollUpdateMessage{}}, hide: true, meta: waBinary.Attrs{"polltype": "vote"}},
		{name: "revoke", chat: chat, message: revoke(), edit: "7"},
		{name: "revoke to own device", chat: chat, message: revoke(), ownRetry: true, edit: "7"},
		{name: "admin revoke", chat: group, message: original.BuildRevoke(group, chat, "OLD"), edit: "8"},
		{name: "edit", chat: chat, message: original.BuildEdit(chat, "OLD", text()), edit: "1"},
		{name: "group edit", chat: group, message: original.BuildEdit(group, "OLD", text()), edit: "1"},
		{name: "status revoke", chat: group, message: status(), edit: "7", meta: waBinary.Attrs{groupStatusMetaFlag: "true", groupStatusMetaOrigin: groupStatusOrigin}},
		{name: "ephemeral status revoke", chat: group, message: &waE2E.Message{EphemeralMessage: futureProof(status())}, edit: "7", meta: waBinary.Attrs{groupStatusMetaFlag: "true", groupStatusMetaOrigin: groupStatusOrigin}},
		{name: "event edit", chat: group, message: &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			SecretEncType: waE2E.SecretEncryptedMessage_EVENT_EDIT.Enum(),
		}}, edit: "1", meta: waBinary.Attrs{"event_type": "edit"}},
		{name: "legacy status event edit", chat: group, message: &waE2E.Message{GroupStatusMessage: futureProof(&waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			SecretEncType: waE2E.SecretEncryptedMessage_EVENT_EDIT.Enum(),
		}})}, edit: "1", meta: waBinary.Attrs{"event_type": "edit", groupStatusMetaFlag: "true"}},
		{name: "legacy status vote", chat: group, message: &waE2E.Message{GroupStatusMessage: futureProof(&waE2E.Message{
			PollUpdateMessage: &waE2E.PollUpdateMessage{},
		})}, hide: true, meta: waBinary.Attrs{"polltype": "vote", groupStatusMetaFlag: "true"}},
		{name: "explicit in receipt", chat: chat, message: revoke(), receipt: "1", edit: "1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := types.MessageID("ID-" + tt.name)
			if err := original.addRecentMessage(ctx, tt.chat, id, tt.message, nil); err != nil {
				t.Fatal(err)
			}
			sender := peer
			if tt.ownRetry {
				sender = types.JID{User: "456", Device: 2, Server: types.HiddenUserServer}
			}
			source := types.MessageSource{Chat: tt.chat, Sender: sender, IsFromMe: tt.ownRetry, IsGroup: tt.chat.Server == types.GroupServer}
			// The receipt comes from the library itself, answering a message that had the attribute.
			receiver := NewClient(peerDevice, nil)
			fromReceiver := installIQResponder(t, receiver, nil)
			received := &waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{"id": string(id), "from": tt.chat, "t": "1", "edit": "7"}, Content: []waBinary.Node{{Tag: "enc"}}}
			receiver.sendRetryReceipt(ctx, received, &types.MessageInfo{ID: id, MessageSource: source}, false, RetryReasonUnknownError)
			receipt := fromReceiver.nodes[len(fromReceiver.nodes)-1]
			if receipt.Tag != "receipt" || receipt.Attrs["edit"] != nil {
				t.Fatalf("receipt = %v", receipt)
			}
			delete(receipt.Attrs, "to")
			receipt.Attrs["from"] = tt.chat
			if tt.receipt != nil {
				receipt.Attrs["edit"] = tt.receipt
			}
			for name, cli := range map[string]*Client{"cache": original, "store": newClient()} {
				sent := installIQResponder(t, cli, nil)
				if err := cli.handleRetryReceipt(ctx, &events.Receipt{MessageSource: source}, receipt); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				resent := sent.nodes[len(sent.nodes)-1]
				if resent.Tag != "message" || resent.Attrs["edit"] != tt.edit {
					t.Errorf("%s: resent %s with edit %v, want %v", name, resent.Tag, resent.Attrs["edit"], tt.edit)
				}
				hidden := resent.GetChildByTag("enc").Attrs["decrypt-fail"] == string(events.DecryptFailHide)
				if want := tt.hide || tt.edit != nil; hidden != want {
					t.Errorf("%s: decrypt-fail hidden = %v, want %v", name, hidden, want)
				}
				// The first send must agree with the retry.
				cli.userDevicesCache = map[types.JID]deviceCache{chat: {devices: []types.JID{peer}}}
				node, _, err := cli.prepareMessageNode(ctx, tt.chat, id, tt.message, []types.JID{chat}, []byte("hi"), nil, &MessageDebugTimings{}, nodeExtraParams{})
				if err != nil {
					t.Fatal(err)
				}
				recipients := node.GetChildByTag("participants")
				if len(recipients.GetChildren()) != 1 {
					t.Fatalf("%s: first send has participants %v", name, recipients)
				}
				if got := recipients.GetChildByTag("to", "enc").Attrs["decrypt-fail"]; (got == string(events.DecryptFailHide)) != hidden {
					t.Errorf("%s: first send has decrypt-fail %v, but the retry hides it: %v", name, got, hidden)
				}
				if tt.receipt == nil && node.Attrs["edit"] != tt.edit {
					t.Errorf("%s: first send has edit %v, want %v", name, node.Attrs["edit"], tt.edit)
				}
				count, meta := countMetaNodes(resent.GetChildren())
				if (count == 1) != (tt.meta != nil) || count > 1 {
					t.Errorf("%s: %d meta nodes", name, count)
				}
				for key, want := range tt.meta {
					if meta[key] != want {
						t.Errorf("%s: meta = %v, want %v", name, meta, tt.meta)
					}
				}
			}
		})
	}
}

func TestRetryOfMessengerMessageAddsNoEdit(t *testing.T) {
	ctx := t.Context()
	cli := NewClient(newSQLiteTestDevice(t), nil)
	peer := types.JID{User: "789", Device: 1, Server: types.MessengerServer}
	if _, _, err := cli.encryptMessageForDevice(ctx, []byte("hi"), peer, signalTestBundle(t, newSQLiteTestDevice(t), 1), nil, nil); err != nil {
		t.Fatal(err)
	}
	fb := &waMsgApplication.MessageApplication{Metadata: &waMsgApplication.MessageApplication_Metadata{FrankingKey: []byte{1}}}
	if err := cli.addRecentMessage(ctx, peer.ToNonAD(), "FB", nil, fb); err != nil {
		t.Fatal(err)
	}
	sent := installIQResponder(t, cli, nil)
	err := cli.handleRetryReceipt(ctx, &events.Receipt{MessageSource: types.MessageSource{Chat: peer.ToNonAD(), Sender: peer}}, &waBinary.Node{
		Tag:     "receipt",
		Attrs:   waBinary.Attrs{"id": "FB", "from": peer, "type": "retry"},
		Content: []waBinary.Node{{Tag: "retry", Attrs: waBinary.Attrs{"id": "FB", "t": "1", "count": "1"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resent := sent.nodes[len(sent.nodes)-1]; resent.Tag != "message" || resent.Attrs["edit"] != nil {
		t.Fatalf("resent %s with edit %v", resent.Tag, resent.Attrs["edit"])
	}
}

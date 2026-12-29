package whatsmeow

import (
	"bytes"
	"errors"
	"maps"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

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

// Sends through SendMessage and compares the group stanza with what a recipient and a retry see.
func TestGroupSendMatchesRetry(t *testing.T) {
	ctx := t.Context()
	device, peerDevice := newSQLiteTestDevice(t), newSQLiteTestDevice(t)
	device.LID = types.JID{User: "456", Device: 1, Server: types.HiddenUserServer}
	peer := types.JID{User: "789", Device: 1, Server: types.HiddenUserServer}
	group := testStatusGroup
	newClient := func() *Client {
		cli := NewClient(device, nil)
		cli.UseRetryMessageStore = true
		cli.groupCache = map[types.JID]*groupMetaCache{group: {Members: []types.JID{peer.ToNonAD()}, AddressingMode: types.AddressingModeLID}}
		cli.userDevicesCache = map[types.JID]deviceCache{peer.ToNonAD(): {devices: []types.JID{peer}}}
		return cli
	}
	original := newClient()
	if _, _, err := original.encryptMessageForDevice(ctx, []byte("hi"), peer, signalTestBundle(t, peerDevice, 1), nil, nil); err != nil {
		t.Fatal(err)
	}
	vote := &waE2E.Message{PollUpdateMessage: &waE2E.PollUpdateMessage{}}
	edit := &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{SecretEncType: waE2E.SecretEncryptedMessage_EVENT_EDIT.Enum()}}
	thread := &types.MsgMetaInfo{ThreadMessageID: "thread", ThreadMessageSenderJID: peer.ToNonAD()}
	conflict := []waBinary.Node{{Tag: "meta", Attrs: waBinary.Attrs{"polltype": "creation", "event_type": "creation", "custom": "1"}}}
	tests := []struct {
		name       string
		message    *waE2E.Message
		meta       *types.MsgMetaInfo
		additional *[]waBinary.Node
		hide       bool
		want       waBinary.Attrs
	}{
		{"text", &waE2E.Message{Conversation: new("hi")}, nil, nil, false, nil},
		{"text in thread", &waE2E.Message{Conversation: new("hi")}, thread, nil, false, waBinary.Attrs{}},
		{"reaction", original.BuildReaction(group, peer, "OLD", "x"), nil, nil, true, nil},
		{"revoke", original.BuildRevoke(group, types.EmptyJID, "OLD"), nil, nil, true, nil},
		{"status revoke", BuildGroupStatusRevoke(group, "OLD"), nil, nil, true, waBinary.Attrs{groupStatusMetaFlag: "true"}},
		{"vote", vote, thread, &conflict, true, waBinary.Attrs{"polltype": "vote", "custom": "1"}},
		{"legacy status vote", &waE2E.Message{GroupStatusMessage: futureProof(vote)}, thread, &conflict, true, waBinary.Attrs{"polltype": "vote", "custom": "1", groupStatusMetaFlag: "true"}},
		{"event edit", edit, thread, &conflict, true, waBinary.Attrs{"event_type": "edit", "custom": "1"}},
		{"ephemeral event edit", &waE2E.Message{EphemeralMessage: futureProof(edit)}, thread, &conflict, true, waBinary.Attrs{"event_type": "edit", "custom": "1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := types.MessageID("ID-" + tt.name)
			sent := installIQResponder(t, original, nil)
			_, err := original.SendMessage(ctx, group, tt.message, SendRequestExtra{ID: id, Meta: tt.meta, AdditionalNodes: tt.additional, Timeout: time.Millisecond})
			if !errors.Is(err, ErrMessageTimedOut) {
				t.Fatal(err)
			}
			first := sent.nodes[len(sent.nodes)-1]
			count, firstMeta := countMetaNodes(first.GetChildren())
			if (count == 1) != (tt.want != nil) || count > 1 {
				t.Fatalf("first send has %d meta nodes", count)
			}
			for key, want := range tt.want {
				if firstMeta[key] != want {
					t.Errorf("first send meta = %v, want %v", firstMeta, tt.want)
				}
			}
			if tt.meta != nil && (firstMeta["thread_msg_id"] != "thread" || firstMeta["thread_msg_sender_jid"] != peer.ToNonAD()) {
				t.Errorf("first send lost the thread: %v", firstMeta)
			}

			// A recipient without the sender key only gets the skmsg.
			receiver := NewClient(peerDevice, nil)
			installIQResponder(t, receiver, nil)
			var failed *events.UndecryptableMessage
			receiver.AddEventHandler(func(evt any) {
				if e, ok := evt.(*events.UndecryptableMessage); ok {
					failed = e
				}
			})
			received := &waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{"from": group, "participant": device.LID, "id": string(id), "t": "1", "type": first.Attrs["type"]}}
			for _, child := range first.GetChildren() {
				if child.Tag == "enc" {
					received.Content = []waBinary.Node{child}
				}
			}
			info, err := receiver.parseMessageInfo(received)
			if err != nil {
				t.Fatal(err)
			}
			receiver.decryptMessages(ctx, info, received)
			if failed == nil || (failed.DecryptFailMode == events.DecryptFailHide) != tt.hide {
				t.Fatalf("undecryptable event = %+v, want hidden %v", failed, tt.hide)
			}

			for name, cli := range map[string]*Client{"cache": original, "store": newClient()} {
				resent := installIQResponder(t, cli, nil)
				receipt := &waBinary.Node{
					Tag:     "receipt",
					Attrs:   waBinary.Attrs{"id": string(id), "from": group, "participant": peer, "type": "retry"},
					Content: []waBinary.Node{{Tag: "retry", Attrs: waBinary.Attrs{"id": string(id), "t": "1", "count": "1"}}},
				}
				if err = cli.handleRetryReceipt(ctx, &events.Receipt{MessageSource: types.MessageSource{Chat: group, Sender: peer, IsGroup: true}}, receipt); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				retry := resent.nodes[len(resent.nodes)-1]
				if count, meta := countMetaNodes(retry.GetChildren()); count > 1 || !maps.Equal(meta, firstMeta) {
					t.Errorf("%s: %d meta nodes with %v, first send had %v", name, count, meta, firstMeta)
				}
				if hidden := retry.GetChildByTag("enc").Attrs["decrypt-fail"] == string(events.DecryptFailHide); hidden != tt.hide {
					t.Errorf("%s: hidden = %v, want %v", name, hidden, tt.hide)
				}
			}
		})
	}
}

func TestRetryStoreFormats(t *testing.T) {
	ctx := t.Context()
	device := newSQLiteTestDevice(t)
	cli := NewClient(device, nil)
	cli.UseRetryMessageStore = true
	message := &waE2E.Message{Conversation: new("hi")}
	meta := &waBinary.Node{Tag: "meta", Attrs: waBinary.Attrs{"thread_msg_id": "thread"}}
	for id, tt := range map[types.MessageID]struct {
		meta   *waBinary.Node
		format string
	}{"PLAIN": {nil, "wa"}, "META": {meta, recentMessageFormatWithMeta}} {
		if err := cli.addRecentMessageWithBiz(ctx, testStatusGroup, id, message, nil, nil, tt.meta); err != nil {
			t.Fatal(err)
		}
		format, payload, err := device.EventBuffer.GetOutgoingEvent(ctx, testStatusGroup, types.EmptyJID, id)
		if err != nil || format != tt.format {
			t.Fatalf("%s: saved as %q, %v", id, format, err)
		}
		loaded, err := parseRecentMessage(format, payload)
		if err != nil || loaded.wa.GetConversation() != "hi" || (loaded.meta != nil) != (tt.meta != nil) {
			t.Fatalf("%s: loaded %+v, %v", id, loaded, err)
		}
		if tt.meta == nil {
			// Rows saved before meta was kept are a bare protobuf.
			if want, _ := proto.Marshal(message); !bytes.Equal(payload, want) {
				t.Fatal("the plain format changed")
			}
			continue
		}
		// Damaged rows are refused without a panic.
		for size := range len(payload) - 1 {
			_, _ = parseRecentMessage(format, payload[:size])
		}
		for _, damaged := range [][]byte{nil, {0}, {200, 1}, bytes.Repeat([]byte{255}, 12), {255, 255, 255, 255, 255, 255, 255, 255, 255, 1}} {
			if _, err = parseRecentMessage(format, damaged); err == nil {
				t.Errorf("accepted damaged payload %v", damaged)
			}
		}
	}
}

func TestRetryStoreReplacesFormat(t *testing.T) {
	ctx := t.Context()
	cli := NewClient(newSQLiteTestDevice(t), nil)
	cli.UseRetryMessageStore = true
	meta := &waBinary.Node{Tag: "meta", Attrs: waBinary.Attrs{"thread_msg_id": "thread"}}
	// The same ID can be sent again, with or without meta.
	for i, saved := range []*waBinary.Node{nil, meta, nil} {
		if err := cli.addRecentMessageWithBiz(ctx, testStatusGroup, "SAME", &waE2E.Message{Conversation: new("hi")}, nil, nil, saved); err != nil {
			t.Fatal(err)
		}
		restarted := NewClient(cli.Store, nil)
		restarted.UseRetryMessageStore = true
		for name, client := range map[string]*Client{"cache": cli, "store": restarted} {
			loaded, err := client.getMessageForRetry(ctx, &events.Receipt{MessageSource: types.MessageSource{Chat: testStatusGroup}}, "SAME")
			if err != nil || loaded.wa.GetConversation() != "hi" || (loaded.meta != nil) != (saved != nil) {
				t.Fatalf("save %d from %s: %+v, %v", i, name, loaded, err)
			}
		}
	}
}

func TestDirectRetryKeepsThread(t *testing.T) {
	ctx := t.Context()
	device, peerDevice := newSQLiteTestDevice(t), newSQLiteTestDevice(t)
	device.LID = types.JID{User: "456", Device: 1, Server: types.HiddenUserServer}
	peer := types.JID{User: "789", Device: 1, Server: types.HiddenUserServer}
	own := types.JID{User: "456", Device: 2, Server: types.HiddenUserServer}
	newClient := func() *Client {
		cli := NewClient(device, nil)
		cli.UseRetryMessageStore = true
		cli.userDevicesCache = map[types.JID]deviceCache{
			peer.ToNonAD(): {devices: []types.JID{peer}},
			own.ToNonAD():  {devices: []types.JID{own}},
		}
		return cli
	}
	original := newClient()
	for _, jid := range []types.JID{peer, own} {
		if _, _, err := original.encryptMessageForDevice(ctx, []byte("hi"), jid, signalTestBundle(t, peerDevice, uint32(jid.Device)), nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	// The client also issues a privacy token in the background, so the hook is installed only once.
	respond := func(node *waBinary.Node) *waBinary.Node { return iqResult(node) }
	restarted := newClient()
	sent := map[*Client]*sentNodes{original: installIQResponder(t, original, respond), restarted: installIQResponder(t, restarted, respond)}
	lastMeta := func(cli *Client) (messages, count int, meta waBinary.Attrs) {
		sent[cli].mu.Lock()
		defer sent[cli].mu.Unlock()
		for _, node := range sent[cli].nodes {
			if node.Tag == "message" {
				messages++
				count, meta = countMetaNodes(node.GetChildren())
			}
		}
		return
	}
	_, err := original.SendMessage(ctx, peer.ToNonAD(), &waE2E.Message{Conversation: new("hi")}, SendRequestExtra{
		ID: "DM", Timeout: time.Millisecond,
		Meta: &types.MsgMetaInfo{ThreadMessageID: "thread", ThreadMessageSenderJID: peer.ToNonAD(), DeprecatedLIDSession: new(false)},
	})
	if !errors.Is(err, ErrMessageTimedOut) {
		t.Fatal(err)
	}
	_, _, want := lastMeta(original)
	if want["thread_msg_id"] != "thread" || want["deprecated_lid_session"] != "false" {
		t.Fatalf("first send meta = %v", want)
	}
	for name, cli := range map[string]*Client{"cache": original, "store": restarted} {
		for _, sender := range []types.JID{peer, own} {
			before, _, _ := lastMeta(cli)
			err = cli.handleRetryReceipt(ctx, &events.Receipt{MessageSource: types.MessageSource{Chat: peer.ToNonAD(), Sender: sender, IsFromMe: sender == own}}, &waBinary.Node{
				Tag:     "receipt",
				Attrs:   waBinary.Attrs{"id": "DM", "from": sender, "type": "retry"},
				Content: []waBinary.Node{{Tag: "retry", Attrs: waBinary.Attrs{"id": "DM", "t": "1", "count": "1"}}},
			})
			if err != nil {
				t.Fatalf("%s to %s: %v", name, sender, err)
			}
			if messages, count, meta := lastMeta(cli); messages != before+1 || count != 1 || !maps.Equal(meta, want) {
				t.Errorf("%s to %s: %d new messages, %d meta nodes with %v, want %v", name, sender, messages-before, count, meta, want)
			}
		}
	}
}

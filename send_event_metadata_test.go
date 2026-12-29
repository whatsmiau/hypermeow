package whatsmeow

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

func TestClassifyingWrappedImageDoesNotMutateMessage(t *testing.T) {
	inner := &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}}
	message := &waE2E.Message{
		EphemeralMessage: &waE2E.FutureProofMessage{Message: inner},
		MessageContextInfo: &waE2E.MessageContextInfo{
			MessageSecret: []byte("outer context"),
		},
	}
	before := proto.Clone(message).(*waE2E.Message)

	if got := getTypeFromMessage(message); got != "media" {
		t.Fatalf("message type = %q, want media", got)
	}
	if got := getMediaTypeFromMessage(message); got != "image" {
		t.Fatalf("media type = %q, want image", got)
	}
	if !proto.Equal(message, before) {
		t.Fatal("message classification mutated the original protobuf")
	}
}

func TestEventSendMetadataForDirectAndWrappedMessages(t *testing.T) {
	eventEditType := waE2E.SecretEncryptedMessage_EVENT_EDIT
	directEdit := &waE2E.Message{
		SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{SecretEncType: &eventEditType},
	}
	wrappedEdit := &waE2E.Message{
		EphemeralMessage: &waE2E.FutureProofMessage{Message: directEdit},
		MessageContextInfo: &waE2E.MessageContextInfo{
			MessageSecret: []byte("outer context"),
		},
	}

	tests := []struct {
		name          string
		message       *waE2E.Message
		wantEventType string
		wantEditAttr  types.EditAttribute
	}{
		{
			name:          "event creation",
			message:       &waE2E.Message{EventMessage: &waE2E.EventMessage{}},
			wantEventType: "creation",
		},
		{
			name:          "direct event edit",
			message:       directEdit,
			wantEventType: "edit",
			wantEditAttr:  types.EditAttributeMessageEdit,
		},
		{
			name:          "ephemeral event edit",
			message:       wrappedEdit,
			wantEventType: "edit",
			wantEditAttr:  types.EditAttributeMessageEdit,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			before := proto.Clone(test.message).(*waE2E.Message)
			msgType := getTypeFromMessage(test.message)
			attrs := waBinary.Attrs{"type": msgType}
			if editAttr := getEditAttribute(test.message); editAttr != types.EditAttributeEmpty {
				attrs["edit"] = string(editAttr)
			}

			if msgType != "event" {
				t.Fatalf("message type = %q, want event", msgType)
			}
			if test.wantEditAttr == types.EditAttributeEmpty {
				if _, ok := attrs["edit"]; ok {
					t.Fatalf("unexpected edit attribute: %v", attrs["edit"])
				}
			} else if got := attrs["edit"]; got != string(test.wantEditAttr) {
				t.Fatalf("edit attribute = %v, want %q", got, test.wantEditAttr)
			}

			content := (&Client{}).getMessageContent(
				waBinary.Node{Tag: "participants"}, test.message, attrs, false, nodeExtraParams{},
			)
			var gotEventType string
			for _, node := range content {
				if node.Tag == "meta" {
					if value, ok := node.Attrs["event_type"].(string); ok {
						gotEventType = value
						break
					}
				}
			}
			if gotEventType != test.wantEventType {
				t.Fatalf("event_type = %q, want %q", gotEventType, test.wantEventType)
			}
			if !proto.Equal(test.message, before) {
				t.Fatal("building event metadata mutated the original protobuf")
			}
		})
	}
}

func TestMessageContentHasOneMetaWithInnerMetadata(t *testing.T) {
	edit := &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
		SecretEncType: waE2E.SecretEncryptedMessage_EVENT_EDIT.Enum(),
	}}
	creation := &waE2E.Message{EventMessage: &waE2E.EventMessage{}}
	vote := &waE2E.Message{PollUpdateMessage: &waE2E.PollUpdateMessage{}}
	poll := &waE2E.Message{PollCreationMessage: &waE2E.PollCreationMessage{}}
	contents := []struct {
		name, msgType, key, value string
		message                   *waE2E.Message
	}{
		{"event edit", "event", "event_type", "edit", edit},
		{"event creation", "event", "event_type", "creation", creation},
		{"poll vote", "poll", "polltype", "vote", vote},
		{"poll creation", "poll", "polltype", "creation", poll},
	}
	wrappers := []struct {
		name   string
		status bool
		wrap   func(*waE2E.Message) *waE2E.Message
	}{
		{"plain", false, func(m *waE2E.Message) *waE2E.Message { return m }},
		{"ephemeral", false, func(m *waE2E.Message) *waE2E.Message { return &waE2E.Message{EphemeralMessage: futureProof(m)} }},
		{"status", true, func(m *waE2E.Message) *waE2E.Message { return &waE2E.Message{GroupStatusMessageV2: futureProof(m)} }},
		{"legacy status", true, func(m *waE2E.Message) *waE2E.Message { return &waE2E.Message{GroupStatusMessage: futureProof(m)} }},
		{"ephemeral legacy status", true, func(m *waE2E.Message) *waE2E.Message {
			return &waE2E.Message{EphemeralMessage: futureProof(&waE2E.Message{GroupStatusMessage: futureProof(m)})}
		}},
		{"legacy status with ephemeral", true, func(m *waE2E.Message) *waE2E.Message {
			return &waE2E.Message{GroupStatusMessage: futureProof(&waE2E.Message{EphemeralMessage: futureProof(m)})}
		}},
	}
	enc := waBinary.Node{Tag: "enc"}
	for _, content := range contents {
		for _, wrapper := range wrappers {
			t.Run(content.name+"/"+wrapper.name, func(t *testing.T) {
				message := wrapper.wrap(content.message)
				before := proto.Clone(message)
				if got := getTypeFromMessage(message); got != content.msgType {
					t.Fatalf("type = %q, want %q", got, content.msgType)
				}
				attrs := waBinary.Attrs{"type": content.msgType}
				thread := &waBinary.Node{Tag: "meta", Attrs: waBinary.Attrs{"thread_msg_id": "thread"}}
				additional := []waBinary.Node{{Tag: "first"}, {Tag: "meta", Attrs: waBinary.Attrs{"custom": "1"}}, {Tag: "last"}}
				sent := (&Client{}).getMessageContent(enc, message, attrs, false, nodeExtraParams{metaNode: thread, additionalNodes: &additional})
				retried := (&Client{}).getRetryMessageContent(enc, &RecentMessage{wa: message}, attrs, false)
				for name, nodes := range map[string][]waBinary.Node{"send": sent, "retry": retried} {
					count, meta := countMetaNodes(nodes)
					if count != 1 || meta[content.key] != content.value || (meta[groupStatusMetaFlag] == "true") != wrapper.status {
						t.Errorf("%s: %d meta nodes with %v", name, count, meta)
					}
				}
				_, meta := countMetaNodes(sent)
				if meta["thread_msg_id"] != "thread" || meta["custom"] != "1" {
					t.Errorf("caller attributes lost: %v", meta)
				}
				var tags []string
				for _, node := range sent {
					tags = append(tags, node.Tag)
				}
				if want := []string{"enc", "meta", "first", "last"}; !slices.Equal(tags, want) {
					t.Errorf("nodes = %v, want %v", tags, want)
				}
				if len(thread.Attrs) != 1 || len(additional) != 3 || len(additional[1].Attrs) != 1 || !proto.Equal(before, message) {
					t.Error("the caller's data was modified")
				}
			})
		}
	}
}

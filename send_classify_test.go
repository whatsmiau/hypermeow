package whatsmeow

import (
	"testing"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

func TestClassifyingEveryWrapper(t *testing.T) {
	wrappers := map[string]func(*waE2E.FutureProofMessage) *waE2E.Message{
		"group status":           func(m *waE2E.FutureProofMessage) *waE2E.Message { return &waE2E.Message{GroupStatusMessage: m} },
		"group status v2":        func(m *waE2E.FutureProofMessage) *waE2E.Message { return &waE2E.Message{GroupStatusMessageV2: m} },
		"view once":              func(m *waE2E.FutureProofMessage) *waE2E.Message { return &waE2E.Message{ViewOnceMessage: m} },
		"view once v2":           func(m *waE2E.FutureProofMessage) *waE2E.Message { return &waE2E.Message{ViewOnceMessageV2: m} },
		"view once v2 extension": func(m *waE2E.FutureProofMessage) *waE2E.Message { return &waE2E.Message{ViewOnceMessageV2Extension: m} },
		"lottie sticker":         func(m *waE2E.FutureProofMessage) *waE2E.Message { return &waE2E.Message{LottieStickerMessage: m} },
		"ephemeral":              func(m *waE2E.FutureProofMessage) *waE2E.Message { return &waE2E.Message{EphemeralMessage: m} },
		"document with caption":  func(m *waE2E.FutureProofMessage) *waE2E.Message { return &waE2E.Message{DocumentWithCaptionMessage: m} },
		"associated child":       func(m *waE2E.FutureProofMessage) *waE2E.Message { return &waE2E.Message{AssociatedChildMessage: m} },
	}
	image := &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}}
	eventEdit := &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
		SecretEncType: waE2E.SecretEncryptedMessage_EVENT_EDIT.Enum(),
	}}
	for name, wrap := range wrappers {
		t.Run(name, func(t *testing.T) {
			for _, msg := range []*waE2E.Message{
				wrap(futureProof(image)),
				{EphemeralMessage: futureProof(wrap(futureProof(image)))},
				wrap(futureProof(&waE2E.Message{EphemeralMessage: futureProof(image)})),
			} {
				if typ, media := getTypeFromMessage(msg), getMediaTypeFromMessage(msg); typ != "media" || media != "image" {
					t.Fatalf("image classified as %q/%q", typ, media)
				}
			}
			msg := wrap(futureProof(eventEdit))
			if typ, edit := getTypeFromMessage(msg), getEditAttribute(msg); typ != "event" || edit != types.EditAttributeMessageEdit {
				t.Fatalf("event edit classified as %q/%q", typ, edit)
			}
			if typ, media := getTypeFromMessage(wrap(futureProof(nil))), getMediaTypeFromMessage(wrap(futureProof(nil))); typ != "text" || media != "" {
				t.Fatalf("empty wrapper classified as %q/%q", typ, media)
			}
		})
	}
}

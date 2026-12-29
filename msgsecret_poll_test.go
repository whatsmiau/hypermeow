package whatsmeow

import (
	"bytes"
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

type fixedMsgSecretStore struct {
	store.MsgSecretStore
	secret []byte
	sender types.JID
}

func (s fixedMsgSecretStore) GetMessageSecret(context.Context, types.JID, types.JID, types.MessageID) ([]byte, types.JID, error) {
	return s.secret, s.sender, nil
}

func TestDecryptPollSecretMessages(t *testing.T) {
	group := types.NewJID("120363000000000000", types.GroupServer)
	creator := types.NewJID("1111", types.HiddenUserServer)
	editor := types.NewJID("2222", types.HiddenUserServer)
	cli := NewClient(&store.Device{
		MsgSecrets: fixedMsgSecretStore{secret: bytes.Repeat([]byte{7}, 32), sender: creator},
	}, nil)
	want := &waE2E.Message{Conversation: proto.String("new option")}
	plaintext, err := proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}

	for encType, key := range map[waE2E.SecretEncryptedMessage_SecretEncType]MsgSecretType{
		waE2E.SecretEncryptedMessage_POLL_ADD_OPTION: "Poll Add Option",
		waE2E.SecretEncryptedMessage_POLL_EDIT:       "Poll Edit",
	} {
		t.Run(encType.String(), func(t *testing.T) {
			ciphertext, iv, err := cli.encryptMsgSecret(t.Context(), editor, group, creator, "POLL", key, plaintext)
			if err != nil {
				t.Fatal(err)
			}
			got, err := cli.DecryptSecretEncryptedMessage(t.Context(), &events.Message{
				Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: group, Sender: editor, IsGroup: true}},
				Message: &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
					TargetMessageKey: &waCommon.MessageKey{
						RemoteJID:   proto.String(group.String()),
						Participant: proto.String(creator.String()),
						ID:          proto.String("POLL"),
					},
					EncPayload:    ciphertext,
					EncIV:         iv,
					SecretEncType: encType.Enum(),
				}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

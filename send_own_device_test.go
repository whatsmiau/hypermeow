package whatsmeow

import (
	"errors"
	"slices"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

func TestGroupSendLooksUpOnlyRecipientLIDs(t *testing.T) {
	ctx := t.Context()
	own := types.JID{User: "123", Device: 1, Server: types.DefaultUserServer}
	otherOwn := types.JID{User: "123", Device: 2, Server: types.DefaultUserServer}
	member := types.JID{User: "789", Server: types.DefaultUserServer}
	lids := map[types.JID]types.JID{
		otherOwn: {User: "456", Device: 2, Server: types.HiddenUserServer},
		member:   {User: "987", Server: types.HiddenUserServer},
	}
	for name, tt := range map[string]struct {
		devices []types.JID
		lookup  []types.JID
	}{
		"only this device":     {[]types.JID{own}, nil},
		"another own device":   {[]types.JID{own, otherOwn}, []types.JID{otherOwn.ToNonAD()}},
		"another member":       {[]types.JID{own, member}, []types.JID{member}},
		"member and own other": {[]types.JID{own, otherOwn, member}, []types.JID{otherOwn.ToNonAD(), member}},
	} {
		t.Run(name, func(t *testing.T) {
			device, peerDevice := newSQLiteTestDevice(t), newSQLiteTestDevice(t)
			device.LID = types.JID{User: "456", Device: 1, Server: types.HiddenUserServer}
			cli := NewClient(device, nil)
			for _, jid := range lids {
				if _, _, err := cli.encryptMessageForDevice(ctx, []byte("hi"), jid, signalTestBundle(t, peerDevice, uint32(jid.Device)), nil, nil); err != nil {
					t.Fatal(err)
				}
			}
			cli.groupCache = map[types.JID]*groupMetaCache{testStatusGroup: {}}
			cli.userDevicesCache = make(map[types.JID]deviceCache)
			for _, jid := range tt.devices {
				user := jid.ToNonAD()
				cached := cli.userDevicesCache[user]
				if len(cached.devices) == 0 {
					cli.groupCache[testStatusGroup].Members = append(cli.groupCache[testStatusGroup].Members, user)
				}
				cached.devices = append(cached.devices, jid)
				cli.userDevicesCache[user] = cached
			}
			var lookup []types.JID
			sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
				var users []waBinary.Node
				list := node.GetChildByTag("usync", "list")
				for _, user := range list.GetChildren() {
					jid := user.AttrGetter().JID("jid")
					lookup = append(lookup, jid)
					for pn, lid := range lids {
						if pn.ToNonAD() == jid {
							users = append(users, waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid}, Content: []waBinary.Node{
								{Tag: "lid", Attrs: waBinary.Attrs{"val": lid.ToNonAD()}},
							}})
						}
					}
				}
				return iqResult(node, waBinary.Node{Tag: "usync", Content: []waBinary.Node{{Tag: "list", Content: users}}})
			})
			_, err := cli.SendMessage(ctx, testStatusGroup, &waE2E.Message{Conversation: new("hi")}, SendRequestExtra{Timeout: time.Millisecond})
			if !errors.Is(err, ErrMessageTimedOut) {
				t.Fatalf("message was not sent: %v", err)
			}
			byUser := func(a, b types.JID) int { return slices.Compare([]byte(a.User), []byte(b.User)) }
			slices.SortFunc(lookup, byUser)
			if !slices.Equal(lookup, tt.lookup) {
				t.Errorf("looked up %v, want %v", lookup, tt.lookup)
			}
			message := sent.nodes[len(sent.nodes)-1]
			if message.Tag != "message" || message.Attrs["phash"] != participantListHashV2(tt.devices) {
				t.Errorf("sent %s with phash %v", message.Tag, message.Attrs["phash"])
			}
			var recipients []types.JID
			participants := message.GetChildByTag("participants")
			for _, to := range participants.GetChildren() {
				recipients = append(recipients, to.AttrGetter().JID("jid"))
				// The session exists only under the LID, so using it proves the lookup result was applied.
				if to.GetChildByTag("enc").Tag == "" {
					t.Errorf("%s got no key", to.Attrs["jid"])
				}
			}
			if want := tt.devices[1:]; len(recipients) != len(want) || slices.ContainsFunc(want, func(jid types.JID) bool { return !slices.Contains(recipients, jid) }) {
				t.Errorf("recipients = %v, want %v", recipients, want)
			}
		})
	}
}

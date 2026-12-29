package whatsmeow

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func bizNodes(content []waBinary.Node) []waBinary.Node {
	var nodes []waBinary.Node
	for _, node := range content {
		if node.Tag == "biz" {
			nodes = append(nodes, node)
		}
	}
	return nodes
}

func generatedBizNodes(message *waE2E.Message, extra *[]waBinary.Node) []waBinary.Node {
	content := (&Client{}).getMessageContent(waBinary.Node{Tag: "enc"}, message, waBinary.Attrs{}, false, nodeExtraParams{additionalNodes: extra})
	return bizNodes(content)
}

func testList() *waE2E.Message {
	return &waE2E.Message{ListMessage: &waE2E.ListMessage{ListType: waE2E.ListMessage_SINGLE_SELECT.Enum()}}
}

func testButtons() *waE2E.Message {
	return &waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{}}
}

func futureProof(m *waE2E.Message) *waE2E.FutureProofMessage {
	return &waE2E.FutureProofMessage{Message: m}
}

func docWithCaption(m *waE2E.Message) *waE2E.Message {
	return &waE2E.Message{DocumentWithCaptionMessage: futureProof(m)}
}

// mixedButtons has the supported form next to a plain buttonsMessage.
func mixedButtons() *waE2E.Message {
	message := docWithCaption(testButtons())
	message.ButtonsMessage = &waE2E.ButtonsMessage{}
	return message
}

// deviceSent wraps the message the same way handleRetryReceipt does for retries
// to our own devices.
func deviceSent(m *waE2E.Message) *waE2E.Message {
	return &waE2E.Message{DeviceSentMessage: &waE2E.DeviceSentMessage{DestinationJID: proto.String("123@s.whatsapp.net"), Message: m}}
}

var (
	listBiz    = waBinary.Node{Tag: "biz", Content: []waBinary.Node{{Tag: "list", Attrs: waBinary.Attrs{"v": "2", "type": "single_select"}}}}
	buttonsBiz = waBinary.Node{Tag: "biz", Content: []waBinary.Node{{Tag: "buttons", Attrs: waBinary.Attrs{}}}}
	// The nodes whatsmiau sends with lists and buttons wrapped in DocumentWithCaptionMessage.
	productListBiz = waBinary.Node{Tag: "biz", Content: []waBinary.Node{{Tag: "list", Attrs: waBinary.Attrs{"type": "product_list", "v": "2"}}}}
	nativeFlowBiz  = waBinary.Node{Tag: "biz", Content: []waBinary.Node{{
		Tag:     "interactive",
		Attrs:   waBinary.Attrs{"type": "native_flow", "v": "1"},
		Content: []waBinary.Node{{Tag: "native_flow", Attrs: waBinary.Attrs{"v": "9", "name": "mixed"}}},
	}}}
)

func assertBizNodes(t *testing.T, got []waBinary.Node, want ...waBinary.Node) {
	t.Helper()
	if len(want) == 0 {
		if len(got) != 0 {
			t.Fatalf("got biz nodes %v, want none", got)
		}
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got biz nodes %v, want %v", got, want)
	}
}

// Without a caller biz node the generated one follows events.UnwrapMessage, as upstream.
func TestGeneratedBizNode(t *testing.T) {
	tests := []struct {
		name    string
		message *waE2E.Message
		want    []waBinary.Node
	}{
		{"direct list", testList(), []waBinary.Node{listBiz}},
		{"direct buttons", testButtons(), []waBinary.Node{buttonsBiz}},
		{"ephemeral list", &waE2E.Message{EphemeralMessage: futureProof(testList())}, []waBinary.Node{listBiz}},
		{"view once buttons", &waE2E.Message{ViewOnceMessage: futureProof(testButtons())}, []waBinary.Node{buttonsBiz}},
		{"view once v2 extension list", &waE2E.Message{ViewOnceMessageV2Extension: futureProof(testList())}, []waBinary.Node{listBiz}},
		{"document with caption list", docWithCaption(testList()), []waBinary.Node{listBiz}},
		{"device sent list", deviceSent(testList()), []waBinary.Node{listBiz}},
		{"device sent buttons", deviceSent(testButtons()), []waBinary.Node{buttonsBiz}},
		{"document with caption buttons", docWithCaption(testButtons()), nil},
		{"device sent document with caption buttons", deviceSent(docWithCaption(testButtons())), nil},
		{"button responses", &waE2E.Message{ButtonsResponseMessage: &waE2E.ButtonsResponseMessage{}}, nil},
		{"text", &waE2E.Message{Conversation: proto.String("hi")}, nil},
		{"empty ephemeral wrapper", &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{}}, nil},
		{"empty device sent wrapper", &waE2E.Message{DeviceSentMessage: &waE2E.DeviceSentMessage{}}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := proto.Clone(tt.message)
			assertBizNodes(t, generatedBizNodes(tt.message, nil), tt.want...)
			if !proto.Equal(tt.message, before) {
				t.Fatal("building the node mutated the message")
			}
		})
	}
}

func TestCallerBizNodeIsSentAlone(t *testing.T) {
	tests := []struct {
		name    string
		message *waE2E.Message
		caller  waBinary.Node
	}{
		{"whatsmiau list", docWithCaption(testList()), productListBiz},
		{"whatsmiau buttons", docWithCaption(testButtons()), nativeFlowBiz},
		{"direct list", testList(), productListBiz},
		{"ephemeral list", &waE2E.Message{EphemeralMessage: futureProof(testList())}, productListBiz},
		{"device sent whatsmiau list", deviceSent(docWithCaption(testList())), productListBiz},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			extra := []waBinary.Node{tt.caller}
			assertBizNodes(t, generatedBizNodes(tt.message, &extra), tt.caller)
		})
	}
}

func TestNativeFlowPreservesURLAndPaymentBizNodes(t *testing.T) {
	cases := []struct {
		button string
		biz    waBinary.Node
	}{
		{"cta_url", nativeFlowBiz},
		{"payment_info", waBinary.Node{Tag: "biz", Attrs: waBinary.Attrs{"native_flow_name": "payment_info"}}},
	}
	for _, tc := range cases {
		t.Run(tc.button, func(t *testing.T) {
			message := &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
				InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{
					NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
						Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{{Name: proto.String(tc.button)}},
					},
				},
			}}
			extra := []waBinary.Node{tc.biz}
			assertBizNodes(t, generatedBizNodes(message, &extra), tc.biz)
		})
	}
}

func TestNonBizAdditionalNodesKeepGeneratedBiz(t *testing.T) {
	extra := []waBinary.Node{{Tag: "bot", Attrs: waBinary.Attrs{"biz_bot": "1"}}}
	content := (&Client{}).getMessageContent(waBinary.Node{Tag: "enc"}, testList(), waBinary.Attrs{}, false, nodeExtraParams{additionalNodes: &extra})
	assertBizNodes(t, bizNodes(content), listBiz)
	found := false
	for _, node := range content {
		if node.Tag == "bot" {
			found = true
		}
	}
	if !found {
		t.Fatal("caller's non-biz node was dropped")
	}
}

func TestCallerBizNodes(t *testing.T) {
	if got := callerBizNodes(nil); got != nil {
		t.Fatalf("got %v for nil additional nodes", got)
	}
	other := waBinary.Node{Tag: "bot"}
	additional := []waBinary.Node{other, productListBiz}
	got := callerBizNodes(&additional)
	assertBizNodes(t, got, productListBiz)
	// The caller may reuse its slice after sending; the stored copy must not change.
	additional[1] = other
	assertBizNodes(t, got, productListBiz)
}

func nativeFlowBizCopy() waBinary.Node {
	return waBinary.Node{Tag: "biz", Attrs: waBinary.Attrs{"raw": []byte("ab")}, Content: []waBinary.Node{{
		Tag:     "interactive",
		Attrs:   waBinary.Attrs{"type": "native_flow", "v": "1"},
		Content: []waBinary.Node{{Tag: "native_flow", Attrs: waBinary.Attrs{"v": "9", "name": "mixed"}, Content: []byte("xy")}},
	}}}
}

// The caller may reuse its nodes for another send and change nested data;
// the copy kept for retries must not change with them.
func TestCallerBizNodesDeepCopy(t *testing.T) {
	ctx := context.Background()
	chat := types.NewJID("5511999999999", types.DefaultUserServer)
	cli := newRetryTestClient()
	additional := []waBinary.Node{nativeFlowBizCopy()}
	if err := cli.addRecentMessageWithBiz(ctx, chat, "MSGID", docWithCaption(testButtons()), nil, callerBizNodes(&additional), nil); err != nil {
		t.Fatal(err)
	}

	caller := additional[0]
	caller.Attrs["raw"].([]byte)[0] = 'Z'
	caller.Attrs["extra"] = "added"
	interactive := caller.Content.([]waBinary.Node)[0]
	interactive.Attrs["type"] = "changed"
	nativeFlow := &interactive.Content.([]waBinary.Node)[0]
	nativeFlow.Attrs["name"] = "changed"
	nativeFlow.Content.([]byte)[0] = 'Z'
	interactive.Content.([]waBinary.Node)[0] = waBinary.Node{Tag: "replaced"}

	rm := cli.getRecentMessage(chat, "MSGID")
	content := cli.getRetryMessageContent(waBinary.Node{Tag: "enc"}, &rm, waBinary.Attrs{}, false)
	assertBizNodes(t, bizNodes(content), nativeFlowBizCopy())

	// Changing what one retry sent must not change the next retry either.
	sent := bizNodes(content)[0]
	sent.Attrs["raw"].([]byte)[0] = 'Z'
	sent.Content.([]waBinary.Node)[0].Attrs["type"] = "changed"
	content = cli.getRetryMessageContent(waBinary.Node{Tag: "enc"}, &rm, waBinary.Attrs{}, false)
	assertBizNodes(t, bizNodes(content), nativeFlowBizCopy())
}

func newRetryTestClient() *Client {
	return &Client{Log: waLog.Noop, recentMessagesMap: make(map[recentMessageKey]cachedRecentMessage, recentMessagesSize)}
}

// Retries rebuild the node from the in-memory cache. They must carry the same
// biz node as the original send, for the recipient, our own devices and groups.
func TestRetryReplaysCallerBizNode(t *testing.T) {
	ctx := context.Background()
	chat := types.NewJID("5511999999999", types.DefaultUserServer)
	group := types.NewJID("123456789", types.GroupServer)
	tests := []struct {
		name    string
		chat    types.JID
		message func() *waE2E.Message
		caller  waBinary.Node
		// prepare applies what handleRetryReceipt does to the cached message.
		prepare func(rm *RecentMessage)
	}{
		{"recipient list", chat, func() *waE2E.Message { return docWithCaption(testList()) }, productListBiz, func(*RecentMessage) {}},
		{"recipient buttons", chat, func() *waE2E.Message { return docWithCaption(testButtons()) }, nativeFlowBiz, func(*RecentMessage) {}},
		{"own device list", chat, func() *waE2E.Message { return docWithCaption(testList()) }, productListBiz, func(rm *RecentMessage) { rm.wa = deviceSent(rm.wa) }},
		{"own device buttons", chat, func() *waE2E.Message { return docWithCaption(testButtons()) }, nativeFlowBiz, func(rm *RecentMessage) { rm.wa = deviceSent(rm.wa) }},
		{"group list", group, func() *waE2E.Message { return docWithCaption(testList()) }, productListBiz, func(rm *RecentMessage) {
			rm.wa.SenderKeyDistributionMessage = &waE2E.SenderKeyDistributionMessage{GroupID: proto.String(group.String())}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := newRetryTestClient()
			additional := []waBinary.Node{tt.caller}
			if err := cli.addRecentMessageWithBiz(ctx, tt.chat, "MSGID", tt.message(), nil, callerBizNodes(&additional), nil); err != nil {
				t.Fatal(err)
			}
			rm, err := cli.getMessageForRetry(ctx, &events.Receipt{MessageSource: types.MessageSource{Chat: tt.chat}}, "MSGID")
			if err != nil || rm == nil {
				t.Fatalf("message not found in cache: %v", err)
			}
			tt.prepare(rm)
			content := cli.getRetryMessageContent(waBinary.Node{Tag: "enc"}, rm, waBinary.Attrs{}, false)
			assertBizNodes(t, bizNodes(content), tt.caller)
			// A second retry must still have exactly one biz node.
			content = cli.getRetryMessageContent(waBinary.Node{Tag: "enc"}, rm, waBinary.Attrs{}, false)
			assertBizNodes(t, bizNodes(content), tt.caller)
		})
	}
}

// Messages without a stored caller biz node (sent without one, or loaded from the
// retry store / GetMessageForRetry) keep upstream's generated node on retry.
func TestRetryWithoutCallerBizNodeGeneratesOne(t *testing.T) {
	ctx := context.Background()
	chat := types.NewJID("5511999999999", types.DefaultUserServer)
	cli := newRetryTestClient()
	if err := cli.addRecentMessage(ctx, chat, "MSGID", testList(), nil); err != nil {
		t.Fatal(err)
	}
	rm := cli.getRecentMessage(chat, "MSGID")
	assertBizNodes(t, bizNodes(cli.getRetryMessageContent(waBinary.Node{Tag: "enc"}, &rm, waBinary.Attrs{}, false)), listBiz)

	fromStore, err := parseRecentMessage("wa", mustMarshal(t, docWithCaption(testList())))
	if err != nil {
		t.Fatal(err)
	}
	assertBizNodes(t, bizNodes(cli.getRetryMessageContent(waBinary.Node{Tag: "enc"}, fromStore, waBinary.Attrs{}, false)), listBiz)
}

func mustMarshal(t *testing.T, m *waE2E.Message) []byte {
	t.Helper()
	buf, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return buf
}

// Buttons in a documentWithCaptionMessage, as whatsmiau sends them, need the caller's biz node.
func TestSendMessageButtonsRequireCallerBizNode(t *testing.T) {
	cli := &Client{Store: &store.Device{}}
	to := types.NewJID("123", types.DefaultUserServer)
	biz, other := []waBinary.Node{nativeFlowBiz}, []waBinary.Node{{Tag: "bot"}}
	tests := []struct {
		name    string
		message *waE2E.Message
		extra   SendRequestExtra
		want    error
	}{
		{"wrapped without biz", docWithCaption(testButtons()), SendRequestExtra{}, ErrButtonsMessageUnsupported},
		{"wrapped with another node", docWithCaption(testButtons()), SendRequestExtra{AdditionalNodes: &other}, ErrButtonsMessageUnsupported},
		// Not refused: it reaches the login check.
		{"wrapped with biz", docWithCaption(testButtons()), SendRequestExtra{AdditionalNodes: &biz}, ErrNotLoggedIn},
		{"device sent without biz", deviceSent(testButtons()), SendRequestExtra{}, ErrButtonsMessageUnsupported},
		{"plain with biz", testButtons(), SendRequestExtra{AdditionalNodes: &biz}, ErrButtonsMessageUnsupported},
		{"device sent with biz", deviceSent(docWithCaption(testButtons())), SendRequestExtra{AdditionalNodes: &biz}, ErrButtonsMessageUnsupported},
		{"plain and wrapped with biz", mixedButtons(), SendRequestExtra{AdditionalNodes: &biz}, ErrButtonsMessageUnsupported},
		{"two wrapped with biz", &waE2E.Message{
			DocumentWithCaptionMessage: futureProof(testButtons()), ViewOnceMessage: futureProof(testButtons()),
		}, SendRequestExtra{AdditionalNodes: &biz}, ErrButtonsMessageUnsupported},
		{"group status with biz", &waE2E.Message{GroupStatusMessage: futureProof(testButtons())}, SendRequestExtra{AdditionalNodes: &biz}, ErrButtonsMessageUnsupported},
		{"wrapper not followed by UnwrapMessage", &waE2E.Message{StatusMentionMessage: futureProof(testButtons())}, SendRequestExtra{}, ErrButtonsMessageUnsupported},
		{"edit", cli.BuildEdit(to, "ID", docWithCaption(testButtons())), SendRequestExtra{}, ErrButtonsMessageUnsupported},
		{"edit with biz", cli.BuildEdit(to, "ID", docWithCaption(testButtons())), SendRequestExtra{AdditionalNodes: &biz}, ErrButtonsMessageUnsupported},
		{"text edit", cli.BuildEdit(to, "ID", &waE2E.Message{Conversation: proto.String("hi")}), SendRequestExtra{}, ErrNotLoggedIn},
		{"reply to buttons", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
			Text: proto.String("hi"), ContextInfo: &waE2E.ContextInfo{QuotedMessage: docWithCaption(testButtons())},
		}}, SendRequestExtra{}, ErrNotLoggedIn},
		{"peer with biz", docWithCaption(testButtons()), SendRequestExtra{AdditionalNodes: &biz, Peer: true}, ErrButtonsMessageUnsupported},
		{"wrapped list", docWithCaption(testList()), SendRequestExtra{}, ErrNotLoggedIn},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := cli.SendMessage(t.Context(), to, tt.message, tt.extra); !errors.Is(err, tt.want) {
				t.Fatalf("got %v, want %v", err, tt.want)
			}
		})
	}
}

// The channel send path carries no additional nodes, so the caller's biz node would be lost.
func TestChannelRefusesButtonsWithCallerBizNode(t *testing.T) {
	relay := &fakeShadowRelay{}
	cli := newTestShadow(t, relay)
	cli.Store.ID = &types.JID{User: "123", Server: types.DefaultUserServer}
	channel := types.NewJID("120363000000001", types.NewsletterServer)
	biz := []waBinary.Node{nativeFlowBiz}
	extra := SendRequestExtra{AdditionalNodes: &biz, Timeout: 5 * time.Millisecond}
	for name, message := range map[string]*waE2E.Message{
		"document with caption":      docWithCaption(testButtons()),
		"device sent":                deviceSent(testButtons()),
		"edit":                       cli.BuildEdit(channel, "POST", testButtons()),
		"edit document with caption": cli.BuildEdit(channel, "POST", docWithCaption(testButtons())),
		"group status":               {GroupStatusMessage: futureProof(testButtons())},
	} {
		if _, err := cli.SendMessage(t.Context(), channel, message, extra); !errors.Is(err, ErrButtonsMessageUnsupported) || relay.sentCount() != 0 {
			t.Fatalf("%s: sends=%d err=%v", name, relay.sentCount(), err)
		}
	}
	text := &waE2E.Message{Conversation: proto.String("post")}
	for i, message := range []*waE2E.Message{text, cli.BuildEdit(channel, "POST", text)} {
		if _, err := cli.SendMessage(t.Context(), channel, message, extra); !errors.Is(err, ErrMessageTimedOut) || relay.sentCount() != i+1 {
			t.Fatalf("text %d: sends=%d err=%v", i, relay.sentCount(), err)
		}
	}
}

func newSQLiteTestDevice(t *testing.T) *store.Device {
	t.Helper()
	ctx := t.Context()
	container, err := sqlstore.New(ctx, "sqlite3", "file:"+filepath.Join(t.TempDir(), "retry.db")+"?_foreign_keys=on", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = container.Close() })
	device := container.NewDevice()
	device.ID = &types.JID{User: "123", Device: 1, Server: types.DefaultUserServer}
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignatureKey: make([]byte, 32), AccountSignature: make([]byte, 64), DeviceSignature: make([]byte, 64),
	}
	if err = device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	return device
}

// Only the in-memory cache keeps the caller's biz node. Buttons that need it must not be retried
// from the retry store or GetMessageForRetry, while lists still are.
func TestRetryRefusesButtonsWithoutCallerBizNode(t *testing.T) {
	ctx := t.Context()
	device := newSQLiteTestDevice(t)
	chat := types.NewJID("5511999999999", types.DefaultUserServer)
	newClient := func(useStore bool) *Client {
		cli := NewClient(device, nil)
		cli.UseRetryMessageStore = useStore
		return cli
	}
	retry := func(cli *Client, id string) error {
		return cli.handleRetryReceipt(ctx, &events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: chat}}, &waBinary.Node{
			Tag:     "receipt",
			Attrs:   waBinary.Attrs{"id": id, "from": chat, "type": "retry"},
			Content: []waBinary.Node{{Tag: "retry", Attrs: waBinary.Attrs{"id": id, "t": "1", "count": "1"}}},
		})
	}

	original := newClient(true)
	biz := []waBinary.Node{nativeFlowBiz}
	if err := original.addRecentMessageWithBiz(ctx, chat, "BUTTONS", docWithCaption(testButtons()), nil, callerBizNodes(&biz), nil); err != nil {
		t.Fatal(err)
	}
	if err := original.addRecentMessage(ctx, chat, "LIST", docWithCaption(testList()), nil); err != nil {
		t.Fatal(err)
	}
	// These retries are allowed, so they go on until they need the missing socket.
	restarted := newClient(true)
	for name, err := range map[string]error{"cached buttons": retry(original, "BUTTONS"), "stored list": retry(restarted, "LIST")} {
		if !errors.Is(err, ErrNotConnected) {
			t.Errorf("%s: got %v, want ErrNotConnected", name, err)
		}
	}
	if err := retry(restarted, "BUTTONS"); !errors.Is(err, ErrButtonsMessageUnsupported) {
		t.Errorf("store: got %v, want ErrButtonsMessageUnsupported", err)
	}
	for name, message := range map[string]*waE2E.Message{
		"document with caption": docWithCaption(testButtons()),
		"device sent":           deviceSent(testButtons()),
		"plain and wrapped":     mixedButtons(),
		"group status":          {GroupStatusMessage: futureProof(testButtons())},
		"edit":                  original.BuildEdit(chat, "ID", docWithCaption(testButtons())),
	} {
		callback := newClient(false)
		callback.GetMessageForRetry = func(types.JID, types.JID, types.MessageID) *waE2E.Message { return message }
		callback.PreRetryCallback = func(*events.Receipt, types.MessageID, int, *waE2E.Message) bool {
			t.Errorf("%s: reached PreRetryCallback", name)
			return false
		}
		if err := retry(callback, "CALLBACK"); !errors.Is(err, ErrButtonsMessageUnsupported) {
			t.Errorf("%s: got %v, want ErrButtonsMessageUnsupported", name, err)
		}
	}
	// Plain buttons sent before SendMessage refused them keep their generated biz node.
	old := newClient(false)
	old.GetMessageForRetry = func(types.JID, types.JID, types.MessageID) *waE2E.Message { return testButtons() }
	if err := retry(old, "OLD"); !errors.Is(err, ErrNotConnected) {
		t.Errorf("old plain buttons: got %v, want ErrNotConnected", err)
	}
}

package whatsmeow

import (
	"context"
	"io"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

// Fails to compile if regenerating internals.go changes a published signature.
var _ interface {
	DownloadAndDecryptToFile(ctx context.Context, url string, mediaKey []byte, appInfo MediaType, fileEncSHA256, fileSHA256 []byte, file File) error
	DownloadPossiblyEncryptedMediaWithRetriesToFile(ctx context.Context, url string, checksum []byte, file File) ([]byte, error)
	DownloadMediaToFile(ctx context.Context, url string, file io.Writer) (int64, []byte, error)
	DownloadEncryptedMediaToFile(ctx context.Context, url string, checksum []byte, file File) ([]byte, error)
	SendRetryReceipt(ctx context.Context, node *waBinary.Node, info *types.MessageInfo, forceIncludeIdentity bool)
} = (*DangerousInternalClient)(nil)

// RecentMessage is exported and was comparable before it kept the biz nodes.
var _ = requireComparable[RecentMessage]

func requireComparable[T comparable]() {}

func TestSendRetryReceiptReason(t *testing.T) {
	cli := NewClient(newSQLiteTestDevice(t), nil)
	sent := installIQResponder(t, cli, nil)
	from := types.NewJID("456", types.HiddenUserServer)
	send := func(id types.MessageID, call func(*waBinary.Node, *types.MessageInfo)) any {
		call(&waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{"id": id, "from": from, "t": "1"}},
			&types.MessageInfo{ID: id, MessageSource: types.MessageSource{Chat: from, Sender: from}})
		retry := sent.nodes[len(sent.nodes)-1].GetChildByTag("retry")
		return retry.Attrs["error"]
	}
	int := cli.DangerousInternals()
	if got := send("PLAIN", func(node *waBinary.Node, info *types.MessageInfo) {
		int.SendRetryReceipt(t.Context(), node, info, false)
	}); got != nil {
		t.Errorf("SendRetryReceipt sent error %v, want none", got)
	}
	if got := send("REASON", func(node *waBinary.Node, info *types.MessageInfo) {
		int.SendRetryReceiptWithReason(t.Context(), node, info, false, 7)
	}); got != "7" {
		t.Errorf("SendRetryReceiptWithReason sent error %v, want 7", got)
	}
}

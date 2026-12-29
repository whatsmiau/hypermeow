package whatsmeow

import (
	"context"
	"io"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

// Fails to compile if regenerating internals.go changes a published signature.
var _ interface {
	DownloadAndDecryptToFile(ctx context.Context, url string, mediaKey []byte, appInfo MediaType, fileEncSHA256, fileSHA256 []byte, file File) error
	DownloadPossiblyEncryptedMediaWithRetriesToFile(ctx context.Context, url string, checksum []byte, file File) ([]byte, error)
	DownloadMediaToFile(ctx context.Context, url string, file io.Writer) (int64, []byte, error)
	DownloadEncryptedMediaToFile(ctx context.Context, url string, checksum []byte, file File) ([]byte, error)
	SendRetryReceipt(ctx context.Context, node *waBinary.Node, info *types.MessageInfo, forceIncludeIdentity bool, reason ...int)
} = (*DangerousInternalClient)(nil)

var _ = func(int *DangerousInternalClient, ctx context.Context, node *waBinary.Node, info *types.MessageInfo) {
	int.SendRetryReceipt(ctx, node, info, false)
	int.SendRetryReceipt(ctx, node, info, false, RetryReasonUnknownError)
}

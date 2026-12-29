package whatsmeow

import (
	"context"
	"io"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

// These methods keep their published signatures while the internal ones changed.
// internals_generate.go skips them.

func (int *DangerousInternalClient) DownloadAndDecryptToFile(ctx context.Context, url string, mediaKey []byte, appInfo MediaType, fileEncSHA256, fileSHA256 []byte, file File) error {
	_, err := int.c.downloadAndDecryptToFile(ctx, url, mediaKey, appInfo, fileEncSHA256, fileSHA256, file)
	return err
}

func (int *DangerousInternalClient) DownloadPossiblyEncryptedMediaWithRetriesToFile(ctx context.Context, url string, checksum []byte, file File) (mac []byte, err error) {
	mac, _, err = int.c.downloadPossiblyEncryptedMediaWithRetriesToFile(ctx, url, checksum, file)
	return
}

func (int *DangerousInternalClient) DownloadMediaToFile(ctx context.Context, url string, file io.Writer) (int64, []byte, error) {
	size, hash, _, err := int.c.downloadMediaToFile(ctx, url, file)
	return size, hash, err
}

func (int *DangerousInternalClient) DownloadEncryptedMediaToFile(ctx context.Context, url string, checksum []byte, file File) ([]byte, error) {
	mac, _, err := int.c.downloadEncryptedMediaToFile(ctx, url, checksum, file)
	return mac, err
}

func (int *DangerousInternalClient) SendRetryReceipt(ctx context.Context, node *waBinary.Node, info *types.MessageInfo, forceIncludeIdentity bool) {
	int.c.sendRetryReceipt(ctx, node, info, forceIncludeIdentity, RetryReasonUnknownError)
}

// SendRetryReceiptWithReason is SendRetryReceipt with an explicit retry reason code.
func (int *DangerousInternalClient) SendRetryReceiptWithReason(ctx context.Context, node *waBinary.Node, info *types.MessageInfo, forceIncludeIdentity bool, reason int) {
	int.c.sendRetryReceipt(ctx, node, info, forceIncludeIdentity, reason)
}

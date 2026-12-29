// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/ecc"
	"github.com/polymorfa/libsignal-protocol-go/groups"
	"github.com/polymorfa/libsignal-protocol-go/keys/prekey"
	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/signalerror"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waConsumerApplication"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waMsgApplication"
	"github.com/polymorfa/hypermeow/proto/waMsgTransport"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// Number of sent messages to cache in memory for handling retry receipts.
const recentMessagesSize = 256

type recentMessageKey struct {
	To types.JID
	ID types.MessageID
}

type RecentMessage struct {
	wa *waE2E.Message
	fb *waMsgApplication.MessageApplication
	// bizNodes are the biz nodes the caller sent with the original message.
	// Only kept in the in-memory cache: messages loaded from the retry store or
	// GetMessageForRetry fall back to the generated biz node, or are not retried
	// if they need the caller's (see buttonsNeedCallerBizNode).
	// A pointer, so that RecentMessage stays comparable.
	bizNodes *[]waBinary.Node
	// meta is the caller's <meta>, kept in the in-memory cache and in the retry store.
	meta *waBinary.Node
}

// recentMessageFormatWithMeta is a "wa" payload preceded by the length of the caller's <meta>
// and the node itself. Messages without one are still saved as "wa".
const recentMessageFormatWithMeta = "wa+meta"

var (
	RetryReasonUnknownError                 = 0
	RetryReasonSignalErrorNoSession         = 1
	RetryReasonSignalErrorInvalidKey        = 2
	RetryReasonSignalErrorInvalidKeyId      = 3
	RetryReasonSignalErrorInvalidMessage    = 4
	RetryReasonSignalErrorInvalidSignature  = 5
	RetryReasonSignalErrorFutureMessage     = 6
	RetryReasonSignalErrorBadMac            = 7
	RetryReasonSignalErrorInvalidSession    = 8
	RetryReasonSignalErrorInvalidMsgKey     = 9
	RetryReasonBadBroadcastEphemeralSetting = 10
	RetryReasonUnknownCompanionNoPrekey     = 11
	RetryReasonAdvFailure                   = 12
	RetryReasonStatusRevokeDelay            = 13
)

func getRetryReasonFromError(err error) int {
	switch {
	case errors.Is(err, signalerror.ErrBadMAC):
		return RetryReasonSignalErrorBadMac
	case errors.Is(err, signalerror.ErrNoSessionForUser),
		errors.Is(err, signalerror.ErrNoSenderKeyForUser):
		return RetryReasonSignalErrorNoSession
	case errors.Is(err, signalerror.ErrWrongMessageVersion),
		errors.Is(err, signalerror.ErrOldMessageVersion),
		errors.Is(err, signalerror.ErrUnknownMessageVersion),
		errors.Is(err, signalerror.ErrIncompleteMessage):
		return RetryReasonSignalErrorInvalidMessage
	case errors.Is(err, signalerror.ErrInvalidSignature),
		errors.Is(err, signalerror.ErrSenderKeyStateVerificationFailed):
		return RetryReasonSignalErrorInvalidSignature
	case errors.Is(err, signalerror.ErrNoSignedPreKey):
		return RetryReasonSignalErrorInvalidKey
	case errors.Is(err, signalerror.ErrNoSenderKeyStateForID):
		return RetryReasonSignalErrorInvalidKeyId
	case errors.Is(err, signalerror.ErrTooFarIntoFuture):
		return RetryReasonSignalErrorFutureMessage
	}
	return RetryReasonUnknownError
}

type cachedRecentMessage struct {
	bizNodes []waBinary.Node
	format   string
	payload  []byte
}

func (rm RecentMessage) IsEmpty() bool {
	return rm.wa == nil && rm.fb == nil
}

func (cli *Client) addRecentMessage(ctx context.Context, to types.JID, id types.MessageID, wa *waE2E.Message, fb *waMsgApplication.MessageApplication) error {
	return cli.addRecentMessageWithBiz(ctx, to, id, wa, fb, nil, nil)
}

func (cli *Client) addRecentMessageWithBiz(ctx context.Context, to types.JID, id types.MessageID, wa *waE2E.Message, fb *waMsgApplication.MessageApplication, bizNodes []waBinary.Node, meta *waBinary.Node) error {
	var payload []byte
	var format string
	var err error
	if wa != nil {
		payload, err = proto.Marshal(wa)
		format = "wa"
	} else if fb != nil {
		payload, err = proto.Marshal(fb)
		format = "fb"
	}
	if err == nil && wa != nil && meta != nil {
		var metaPayload []byte
		metaPayload, err = waBinary.Marshal(*meta)
		payload = slices.Concat(binary.AppendUvarint(nil, uint64(len(metaPayload))), metaPayload, payload)
		format = recentMessageFormatWithMeta
	}
	if err != nil {
		return fmt.Errorf("failed to marshal message for retry cache: %w", err)
	}
	if cli.UseRetryMessageStore && payload != nil {
		err = cli.Store.EventBuffer.AddOutgoingEvent(ctx, to, id, format, payload)
		if err != nil {
			return fmt.Errorf("failed to add message to retry store: %w", err)
		}
		if time.Since(cli.lastRetryStoreClear) > 12*time.Hour {
			err = cli.Store.EventBuffer.DeleteOldOutgoingEvents(ctx)
			if err != nil {
				return fmt.Errorf("failed to clear old messages from retry store: %w", err)
			}
		}
	}
	cli.recentMessagesLock.Lock()
	key := recentMessageKey{to, id}
	if cli.recentMessagesMap == nil {
		cli.recentMessagesMap = make(map[recentMessageKey]cachedRecentMessage)
	}
	if _, exists := cli.recentMessagesMap[key]; exists {
		cli.recentMessagesMap[key] = cachedRecentMessage{format: format, payload: payload, bizNodes: bizNodes}
		cli.recentMessagesLock.Unlock()
		return nil
	}
	if len(cli.recentMessagesList) < recentMessagesSize {
		cli.recentMessagesList = append(cli.recentMessagesList, key)
	} else {
		delete(cli.recentMessagesMap, cli.recentMessagesList[cli.recentMessagesPtr])
		cli.recentMessagesList[cli.recentMessagesPtr] = key
		cli.recentMessagesPtr = (cli.recentMessagesPtr + 1) % recentMessagesSize
	}
	cli.recentMessagesMap[key] = cachedRecentMessage{format: format, payload: payload, bizNodes: bizNodes}
	cli.recentMessagesLock.Unlock()
	return nil
}

func (cli *Client) getRecentMessage(to types.JID, id types.MessageID) RecentMessage {
	cli.recentMessagesLock.RLock()
	cached, ok := cli.recentMessagesMap[recentMessageKey{to, id}]
	cli.recentMessagesLock.RUnlock()
	if !ok {
		return RecentMessage{}
	}
	message, err := parseRecentMessage(cached.format, cached.payload)
	if err != nil {
		return RecentMessage{}
	}
	if len(cached.bizNodes) > 0 {
		message.bizNodes = &cached.bizNodes
	}
	return *message
}

func (cli *Client) getMessageForRetry(ctx context.Context, receipt *events.Receipt, messageID types.MessageID) (*RecentMessage, error) {
	msg := cli.getRecentMessage(receipt.Chat, messageID)
	if !msg.IsEmpty() {
		cli.Log.Debugf("Found message in local cache to accept retry receipt for %s/%s from %s", receipt.Chat, messageID, receipt.Sender)
		return &msg, nil
	}
	var altChat types.JID
	var err error
	switch receipt.Chat.Server {
	case types.DefaultUserServer:
		altChat, err = cli.Store.LIDs.GetLIDForPN(ctx, receipt.Chat)
	case types.HiddenUserServer:
		altChat, err = cli.Store.LIDs.GetPNForLID(ctx, receipt.Chat)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get alternate JID for %s: %w", receipt.Chat, err)
	} else if !altChat.IsEmpty() {
		msg = cli.getRecentMessage(altChat, messageID)
		if !msg.IsEmpty() {
			cli.Log.Debugf("Found message in local cache with alternate chat JID %s to accept retry receipt for %s/%s from %s", altChat, receipt.Chat, messageID, receipt.Sender)
			return &msg, nil
		}
	}
	if cli.UseRetryMessageStore {
		format, buf, err := cli.Store.EventBuffer.GetOutgoingEvent(ctx, receipt.Chat, altChat, messageID)
		if err != nil {
			return nil, fmt.Errorf("failed to get message from retry store: %w", err)
		}
		return parseRecentMessage(format, buf)
	}
	waMsg := cli.GetMessageForRetry(receipt.Sender, receipt.Chat, messageID)
	if waMsg != nil {
		cli.Log.Debugf("Found message in GetMessageForRetry to accept retry receipt for %s/%s from %s", receipt.Chat, messageID, receipt.Sender)
		return &RecentMessage{wa: waMsg}, nil
	}
	return nil, nil
}

func parseRecentMessage(format string, buf []byte) (*RecentMessage, error) {
	var rm RecentMessage
	var err error
	switch format {
	case recentMessageFormatWithMeta:
		length, size := binary.Uvarint(buf)
		if size <= 0 || length > uint64(len(buf)-size) {
			return nil, errors.New("invalid meta length in retry store")
		}
		metaPayload, waPayload := buf[size:size+int(length)], buf[size+int(length):]
		if metaPayload, err = waBinary.Unpack(metaPayload); err != nil {
			return nil, fmt.Errorf("failed to unpack meta in retry store: %w", err)
		} else if rm.meta, err = waBinary.Unmarshal(metaPayload); err != nil {
			return nil, fmt.Errorf("failed to unmarshal meta in retry store: %w", err)
		}
		rm.wa = &waE2E.Message{}
		err = proto.Unmarshal(waPayload, rm.wa)
	case "wa":
		rm.wa = &waE2E.Message{}
		err = proto.Unmarshal(buf, rm.wa)
	case "fb":
		rm.fb = &waMsgApplication.MessageApplication{}
		err = proto.Unmarshal(buf, rm.fb)
	default:
		err = fmt.Errorf("unknown format in retry store: %s", format)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal payload in retry store: %w", err)
	}
	return &rm, nil
}

const recreateSessionTimeout = 1 * time.Hour

func (cli *Client) shouldRecreateSession(ctx context.Context, retryCount int, jid types.JID) (reason string, recreate bool) {
	cli.sessionRecreateHistoryLock.Lock()
	defer cli.sessionRecreateHistoryLock.Unlock()
	ensureMap(&cli.sessionRecreateHistory)
	now := time.Now()
	if len(cli.sessionRecreateHistory) >= maxSessionRecreateHistoryItems {
		pruneExpiredCache(cli.sessionRecreateHistory, now.Add(-recreateSessionTimeout))
	}
	if contains, err := cli.Store.ContainsSession(ctx, jid.SignalAddress()); err != nil {
		return "", false
	} else if !contains {
		putBoundedCache(cli.sessionRecreateHistory, jid, now, maxSessionRecreateHistoryItems)
		return "we don't have a Signal session with them", true
	} else if retryCount < 2 {
		return "", false
	}
	prevTime, ok := cli.sessionRecreateHistory[jid]
	if !ok || prevTime.Add(recreateSessionTimeout).Before(now) {
		putBoundedCache(cli.sessionRecreateHistory, jid, now, maxSessionRecreateHistoryItems)
		return "retry count > 1 and over an hour since last recreation", true
	}
	return "", false
}

type incomingRetryKey struct {
	jid       types.JID
	messageID types.MessageID
}

func (cli *Client) tryHandleRetryReceipt(ctx context.Context, receipt *events.Receipt, node *waBinary.Node) {
	var cancelled bool
	defer func() {
		err := recover()
		if err != nil {
			cli.Log.Errorf("Retry receipt handler panicked: %v\n%s", err, debug.Stack())
		}
	}()
	defer cli.maybeDeferredAck(ctx, node)(&cancelled)
	if cli.retrySema != nil {
		err := cli.retrySema.Acquire(ctx, 1)
		if err != nil {
			return
		}
		defer cli.retrySema.Release(1)
	}
	err := cli.handleRetryReceipt(ctx, receipt, node)
	if err != nil {
		cli.Log.Errorf("Failed to handle retry receipt for %s/%s from %s: %v", receipt.Chat, receipt.MessageIDs[0], receipt.Sender, err)
		cancelled = errors.Is(err, context.Canceled) || errors.Is(err, ErrNotConnected)
	}
}

// handleRetryReceipt handles an incoming retry receipt for an outgoing message.
// acceptIncomingRetry counts a retry request from sender for messageID and
// reports whether it is still within the limits.
func (cli *Client) acceptIncomingRetry(sender types.JID, messageID types.MessageID) bool {
	retryKey := incomingRetryKey{sender, messageID}
	cli.incomingRetryRequestCounterLock.Lock()
	internalCounter, accepted := incrementBoundedCounter(
		ensureMap(&cli.incomingRetryRequestCounter),
		retryKey,
		maxIncomingRetryEntries,
		&cli.incomingRetryRequestCounterReset,
		time.Now(),
	)
	cli.incomingRetryRequestCounterLock.Unlock()
	if !accepted {
		cli.Log.Warnf("Dropping retry request from %s for %s: retry counter capacity reached", messageID, sender)
		return false
	}
	if internalCounter >= 10 {
		cli.Log.Warnf("Dropping retry request from %s for %s: internal retry counter is %d", messageID, sender, internalCounter)
		return false
	}
	return true
}

func (cli *Client) handleRetryReceipt(ctx context.Context, receipt *events.Receipt, node *waBinary.Node) error {
	if cli.isShadow() && receipt.IsGroup {
		return ErrShadowGroupUnsupported
	}
	retryChild, ok := node.GetOptionalChildByTag("retry")
	if !ok {
		return &ElementMissingError{Tag: "retry", In: "retry receipt"}
	}
	ag := retryChild.AttrGetter()
	messageID := ag.String("id")
	timestamp := ag.UnixTime("t")
	retryCount := ag.Int("count")
	if !ag.OK() {
		return ag.Error()
	}
	if cli.isRemoteSignal() {
		// The remote store keeps the sent message; this client never had
		// its plaintext.
		return cli.handleRetryReceiptRemote(ctx, receipt, node, messageID, retryCount)
	}
	msg, err := cli.getMessageForRetry(ctx, receipt, messageID)
	if err != nil {
		return err
	} else if msg == nil {
		return fmt.Errorf("couldn't find message %s", messageID)
	}
	if msg.bizNodes == nil && buttonsNeedCallerBizNode(msg.wa) {
		return fmt.Errorf("can't retry %s without its original biz node: %w", messageID, ErrButtonsMessageUnsupported)
	}
	if cli.isShadow() && msg.fb != nil {
		return ErrShadowV3Unsupported
	}
	var fbConsumerMsg *waConsumerApplication.ConsumerApplication
	if msg.fb != nil {
		subProto, ok := msg.fb.GetPayload().GetSubProtocol().GetSubProtocol().(*waMsgApplication.MessageApplication_SubProtocolPayload_ConsumerMessage)
		if ok {
			fbConsumerMsg, err = subProto.Decode()
			if err != nil {
				return fmt.Errorf("failed to decode consumer message for retry: %w", err)
			}
		}
	}

	if !cli.acceptIncomingRetry(receipt.Sender, messageID) {
		return nil
	}

	var fbSKDM *waMsgTransport.MessageTransport_Protocol_Ancillary_SenderKeyDistributionMessage
	var fbDSM *waMsgTransport.MessageTransport_Protocol_Integral_DeviceSentMessage
	if receipt.IsGroup {
		builder := groups.NewGroupSessionBuilder(cli.Store, pbSerializer)
		senderKeyName := protocol.NewSenderKeyName(receipt.Chat.String(), cli.getOwnLID().SignalAddress())
		signalSKDMessage, err := builder.Create(ctx, senderKeyName)
		if err != nil {
			cli.Log.Warnf("Failed to create sender key distribution message to include in retry of %s in %s to %s: %v", messageID, receipt.Chat, receipt.Sender, err)
		} else if msg.wa != nil {
			msg.wa.SenderKeyDistributionMessage = &waE2E.SenderKeyDistributionMessage{
				GroupID:                             new(receipt.Chat.String()),
				AxolotlSenderKeyDistributionMessage: signalSKDMessage.Serialize(),
			}
		} else {
			fbSKDM = &waMsgTransport.MessageTransport_Protocol_Ancillary_SenderKeyDistributionMessage{
				GroupID:                             new(receipt.Chat.String()),
				AxolotlSenderKeyDistributionMessage: signalSKDMessage.Serialize(),
			}
		}
	} else if receipt.IsFromMe {
		if msg.wa != nil {
			msg.wa = &waE2E.Message{
				DeviceSentMessage: &waE2E.DeviceSentMessage{
					DestinationJID: new(receipt.Chat.String()),
					Message:        msg.wa,
				},
			}
		} else {
			fbDSM = &waMsgTransport.MessageTransport_Protocol_Integral_DeviceSentMessage{
				DestinationJID: new(receipt.Chat.String()),
			}
		}
	}

	// TODO pre-retry callback for fb
	if cli.PreRetryCallback != nil && !cli.PreRetryCallback(receipt, messageID, retryCount, msg.wa) {
		cli.Log.Debugf("Cancelled retry receipt in PreRetryCallback")
		return nil
	}

	var plaintext, frankingTag []byte
	if msg.wa != nil {
		if receipt.Sender.ToNonAD() == types.MuseJID {
			plaintext, err = cli.encryptWASAMessage(ctx, types.MuseJID, messageID, msg.wa)
		} else {
			plaintext, err = proto.Marshal(msg.wa)
		}
		if err != nil {
			return fmt.Errorf("failed to prepare message for retry: %w", err)
		}
	} else {
		plaintext, err = proto.Marshal(msg.fb)
		if err != nil {
			return fmt.Errorf("failed to marshal consumer message: %w", err)
		}
		frankingHash := hmac.New(sha256.New, msg.fb.GetMetadata().GetFrankingKey())
		frankingHash.Write(plaintext)
		frankingTag = frankingHash.Sum(nil)
	}
	// A hosted device keeps its own Signal address; receipt.Sender is normalized to the regular server.
	retryDevice, sessionJID := receipt.Sender, receipt.Sender
	hostedSender, isHostedSender := rawHostedSender(node)
	if isHostedSender {
		retryDevice = hostedSender
		sessionJID = cli.hostedSignalJID(ctx, hostedSender)
	}
	_, hasKeys := node.GetOptionalChildByTag("keys")
	var bundle *prekey.Bundle
	if hasKeys {
		bundle, err = nodeToPreKeyBundle(uint32(retryDevice.Device), *node)
		if err != nil {
			return fmt.Errorf("failed to read prekey bundle in retry receipt: %w", err)
		}
	} else if reason, recreate := cli.shouldRecreateSession(ctx, retryCount, sessionJID); recreate {
		cli.Log.Debugf("Fetching prekeys for %s for handling retry receipt with no prekey bundle because %s", retryDevice, reason)
		var keys map[types.JID]preKeyResp
		keys, err = cli.fetchPreKeys(ctx, []types.JID{retryDevice})
		if err != nil {
			return err
		}
		bundle, err = keys[retryDevice].bundle, keys[retryDevice].err
		if err != nil {
			return fmt.Errorf("failed to fetch prekeys: %w", err)
		} else if bundle == nil {
			return fmt.Errorf("didn't get prekey bundle for %s (response size: %d)", retryDevice, len(keys))
		}
	}
	encAttrs := waBinary.Attrs{}
	var msgAttrs messageAttrs
	if msg.wa != nil {
		msgAttrs.MediaType = getMediaTypeFromMessage(msg.wa)
		msgAttrs.Type = getTypeFromMessage(msg.wa)
		if hidesDecryptFail(msg.wa) {
			encAttrs["decrypt-fail"] = string(events.DecryptFailHide)
		}
	} else if fbConsumerMsg != nil {
		msgAttrs = getAttrsFromFBMessage(fbConsumerMsg)
	} else {
		msgAttrs.Type = "text"
	}
	if msgAttrs.MediaType != "" {
		encAttrs["mediatype"] = msgAttrs.MediaType
	}
	var encrypted *waBinary.Node
	var includeDeviceIdentity bool
	if msg.wa != nil {
		encryptionIdentity := receipt.Sender
		if isHostedSender {
			encryptionIdentity = sessionJID
		} else if receipt.Sender.Server == types.DefaultUserServer {
			lidForPN, err := cli.Store.LIDs.GetLIDForPN(ctx, receipt.Sender)
			if err != nil {
				cli.Log.Warnf("Failed to get LID for %s: %v", receipt.Sender, err)
			} else if !lidForPN.IsEmpty() {
				cli.migrateSessionStore(ctx, receipt.Sender, lidForPN)
				encryptionIdentity = lidForPN
			}
		}
		retryCtx := ctx
		if !receipt.IsGroup && !isHostedSender && cli.isPQRetryPeer(node) && pqEligibleDevice(encryptionIdentity) && cli.pqSignalGates().oneToOne() {
			retryCtx, bundle, err = cli.preparePQRetrySession(ctx, encryptionIdentity, bundle, hasKeys)
			if err != nil {
				return fmt.Errorf("failed to prepare sessions for retry: %w", err)
			}
		}
		encrypted, includeDeviceIdentity, err = cli.encryptMessageForDevice(retryCtx, plaintext, encryptionIdentity, bundle, encAttrs, nil)
	} else {
		encrypted, err = cli.encryptMessageForDeviceV3(ctx, &waMsgTransport.MessageTransport_Payload{
			ApplicationPayload: &waCommon.SubProtocol{
				Payload: plaintext,
				Version: proto.Int32(FBMessageApplicationVersion),
			},
			FutureProof: waCommon.FutureProofBehavior_PLACEHOLDER.Enum(),
		}, fbSKDM, fbDSM, receipt.Sender, bundle, encAttrs)
	}
	if err != nil {
		return fmt.Errorf("failed to encrypt message for retry: %w", err)
	}
	encrypted.Attrs["count"] = retryCount

	attrs := waBinary.Attrs{
		"to":   node.Attrs["from"],
		"type": msgAttrs.Type,
		"id":   messageID,
		"t":    timestamp.Unix(),
	}
	if !receipt.IsGroup {
		attrs["device_fanout"] = false
	}
	if participant, ok := node.Attrs["participant"]; ok {
		attrs["participant"] = participant
	}
	if recipient, ok := node.Attrs["recipient"]; ok {
		attrs["recipient"] = recipient
	}
	if edit, ok := node.Attrs["edit"]; ok {
		attrs["edit"] = edit
	} else if msg.wa != nil {
		if editAttr := getEditAttribute(msg.wa); editAttr != "" {
			attrs["edit"] = string(editAttr)
		}
	}
	var content []waBinary.Node
	if msg.wa != nil {
		content = cli.getRetryMessageContent(*encrypted, msg, attrs, includeDeviceIdentity)
	} else {
		content = []waBinary.Node{
			*encrypted,
			{Tag: "franking", Content: []waBinary.Node{{Tag: "franking_tag", Content: frankingTag}}},
		}
	}
	err = cli.sendNode(ctx, waBinary.Node{
		Tag:     "message",
		Attrs:   attrs,
		Content: content,
	})
	if err != nil {
		return fmt.Errorf("failed to send retry message: %w", err)
	}
	cli.Log.Debugf("Sent retry #%d for %s/%s to %s", retryCount, receipt.Chat, messageID, receipt.Sender)
	return nil
}

func (cli *Client) cancelDelayedRequestFromPhone(msgID types.MessageID) {
	if !cli.AutomaticMessageRerequestFromPhone || cli.MessengerConfig != nil {
		return
	}
	cli.pendingPhoneRerequestsLock.RLock()
	cancelPendingRequest, ok := cli.pendingPhoneRerequests[msgID]
	if ok {
		cancelPendingRequest()
	}
	cli.pendingPhoneRerequestsLock.RUnlock()
}

// RequestFromPhoneDelay specifies how long to wait for the sender to resend the message before requesting from your phone.
// This is only used if Client.AutomaticMessageRerequestFromPhone is true.
var RequestFromPhoneDelay = 5 * time.Second

func (cli *Client) delayedRequestMessageFromPhone(info *types.MessageInfo) {
	if !cli.AutomaticMessageRerequestFromPhone || cli.MessengerConfig != nil {
		return
	}
	cli.pendingPhoneRerequestsLock.Lock()
	_, alreadyRequesting := cli.pendingPhoneRerequests[info.ID]
	if alreadyRequesting {
		cli.pendingPhoneRerequestsLock.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(cli.BackgroundEventCtx)
	defer cancel()
	ensureMap(&cli.pendingPhoneRerequests)[info.ID] = cancel
	cli.pendingPhoneRerequestsLock.Unlock()

	defer func() {
		cli.pendingPhoneRerequestsLock.Lock()
		delete(cli.pendingPhoneRerequests, info.ID)
		cli.pendingPhoneRerequestsLock.Unlock()
	}()
	select {
	case <-time.After(RequestFromPhoneDelay):
	case <-ctx.Done():
		cli.Log.Debugf("Cancelled delayed request for message %s from phone", info.ID)
		return
	}
	cli.immediateRequestMessageFromPhone(ctx, info)
}

func (cli *Client) immediateRequestMessageFromPhone(ctx context.Context, info *types.MessageInfo) {
	if !cli.AutomaticMessageRerequestFromPhone || cli.MessengerConfig != nil {
		return
	}
	_, err := cli.SendPeerMessage(ctx, cli.BuildUnavailableMessageRequest(info.Chat, info.Sender, info.ID))
	if err != nil {
		cli.Log.Warnf("Failed to send request for unavailable message %s to phone: %v", info.ID, err)
	} else {
		cli.Log.Debugf("Requested message %s from phone", info.ID)
	}
}

func (cli *Client) clearDelayedMessageRequests() {
	cli.pendingPhoneRerequestsLock.Lock()
	defer cli.pendingPhoneRerequestsLock.Unlock()
	for _, cancel := range cli.pendingPhoneRerequests {
		cancel()
	}
}

// sendRetryReceipt sends a retry receipt for an incoming message.
func (cli *Client) sendRetryReceipt(ctx context.Context, node *waBinary.Node, info *types.MessageInfo, forceIncludeIdentity bool, errorCode int) {
	id, _ := node.Attrs["id"].(string)
	children := node.GetChildren()
	var retryCountInMsg int
	if len(children) == 1 && children[0].Tag == "enc" {
		retryCountInMsg = children[0].AttrGetter().OptionalInt("count")
	}

	cli.messageRetriesLock.Lock()
	retryCount, accepted := incrementBoundedCounter(
		ensureMap(&cli.messageRetries),
		id,
		maxMessageRetryEntries,
		&cli.messageRetriesReset,
		time.Now(),
	)
	if !accepted {
		cli.messageRetriesLock.Unlock()
		cli.Log.Warnf("Not sending retry receipt for %s: retry counter capacity reached", id)
		return
	}
	// In case the message is a retry response, and we restarted in between, find the count from the message
	if retryCount == 1 && retryCountInMsg > 0 {
		retryCount = retryCountInMsg + 1
		cli.messageRetries[id] = retryCount
	}
	cli.messageRetriesLock.Unlock()
	if retryCount >= 5 {
		cli.Log.Warnf("Not sending any more retry receipts for %s", id)
		return
	}
	cli.validatePreKeyDigestForRetry(ctx, retryCount)
	if retryCount == 1 {
		if cli.SynchronousAck {
			cli.immediateRequestMessageFromPhone(ctx, info)
		} else {
			go cli.delayedRequestMessageFromPhone(info)
		}
	}

	var registrationIDBytes [4]byte
	binary.BigEndian.PutUint32(registrationIDBytes[:], cli.Store.RegistrationID)
	attrs := buildBaseReceipt(info.ID, node)
	attrs["type"] = "retry"
	if info.Type == "peer_msg" && info.IsFromMe {
		attrs["category"] = "peer"
	}

	retryAttrs := waBinary.Attrs{
		"count": retryCount,
		"id":    id,
		"t":     node.Attrs["t"],
		"v":     1,
	}

	if errorCode != 0 {
		retryAttrs["error"] = errorCode
	}

	payload := waBinary.Node{
		Tag:   "receipt",
		Attrs: attrs,
		Content: []waBinary.Node{
			{Tag: "retry", Attrs: retryAttrs},
			{Tag: "registration", Content: registrationIDBytes[:]},
		},
	}
	if retryCount > 1 || forceIncludeIdentity {
		if key, err := cli.Store.PreKeys.GenOnePreKey(ctx); err != nil {
			cli.Log.Errorf("Failed to get prekey for retry receipt: %v", err)
		} else if deviceIdentity, err := proto.Marshal(cli.Store.Account); err != nil {
			cli.Log.Errorf("Failed to marshal account info: %v", err)
			return
		} else {
			keys := []waBinary.Node{
				{Tag: "type", Content: []byte{ecc.DjbType}},
				{Tag: "identity", Content: cli.Store.IdentityKey.Pub[:]},
				preKeyToNode(key),
				preKeyToNode(cli.Store.SignedPreKey),
			}
			if cli.isPQRetryPeer(node) {
				if pqKey, ok := cli.latestKyberLastResortNode(ctx); ok {
					keys = append(keys, pqKey)
				}
			}
			payload.Content = append(payload.GetChildren(), waBinary.Node{
				Tag:     "keys",
				Content: append(keys, waBinary.Node{Tag: "device-identity", Content: deviceIdentity}),
			})
		}
	}
	err := cli.sendNode(ctx, payload)
	if err != nil {
		cli.Log.Errorf("Failed to send retry receipt for %s: %v", id, err)
	}
}

// getRetryMessageContent rebuilds the content of a retried WA message, replaying
// the caller's biz and meta nodes from the original send so the retry matches it.
func (cli *Client) getRetryMessageContent(encrypted waBinary.Node, msg *RecentMessage, attrs waBinary.Attrs, includeDeviceIdentity bool) []waBinary.Node {
	extraParams := nodeExtraParams{metaNode: msg.meta}
	if msg.bizNodes != nil {
		biz := cloneNodes(*msg.bizNodes)
		extraParams.additionalNodes = &biz
	}
	return cli.getMessageContent(encrypted, msg.wa, attrs, includeDeviceIdentity, extraParams)
}

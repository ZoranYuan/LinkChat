package read

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	"IM_backend/configs"
	eventport "IM_backend/core/application/ports/events"
	inboxport "IM_backend/core/application/ports/inbox"
	realtimeport "IM_backend/core/application/ports/realtime"
	"IM_backend/core/application/ports/transaction"
	domainconversation "IM_backend/core/domain/conversation"
	domainmessage "IM_backend/core/domain/message"
	"IM_backend/core/infra/mq/kafka"
)

// ─────────────────────────────────────────────────────────────────────────────
// ReadReceiptHandler：消费 message.read.receipt，逐条处理。
// 实现 kafka.ManagedHandler：Handle 不调 Complete，由 consumer 统一收口
// 「重试 → 死信 → Complete」。确定性失败用 NonRetryable 包装直接进死信，
// 瞬时失败返回普通 error 触发分区内退避重试。
// ─────────────────────────────────────────────────────────────────────────────

type ReadReceiptHandler struct {
	config                     configs.Config
	inbox                      inboxport.InboxRepository
	txManager                  transaction.Manager
	messageRepository          domainmessage.MessageRepository
	conversationRepository     domainconversation.ConversationRepository
	userConversationRepository domainconversation.UserConversationRepository
	userDelivery               realtimeport.UserDelivery
}

func NewReadReceiptHandler(
	config configs.Config,
	inbox inboxport.InboxRepository,
	txManager transaction.Manager,
	messageRepository domainmessage.MessageRepository,
	conversationRepository domainconversation.ConversationRepository,
	userConversationRepository domainconversation.UserConversationRepository,
	userDelivery realtimeport.UserDelivery,
) *ReadReceiptHandler {
	return &ReadReceiptHandler{
		config:                     config,
		inbox:                      inbox,
		txManager:                  txManager,
		messageRepository:          messageRepository,
		conversationRepository:     conversationRepository,
		userConversationRepository: userConversationRepository,
		userDelivery:               userDelivery,
	}
}

func (h *ReadReceiptHandler) Topic() string { return h.config.Kafka.Topics.MessageReadReceipt }

// Managed 标记本 handler 由 consumer 统一管理 Complete / 重试 / 死信。
func (h *ReadReceiptHandler) Managed() {}

// Handle 处理一条已读事件。约定：成功返回 nil，失败返回 error，绝不自行 Complete。
func (h *ReadReceiptHandler) Handle(ctx context.Context, item *kafka.MessageItem) error {
	var e eventport.ReadReceiptEvent
	if err := json.Unmarshal(item.Record.Value, &e); err != nil ||
		e.UserID == "" || e.ConversationID == "" || e.LastReadSeq <= 0 {
		return eventport.NonRetryable(fmt.Errorf("已读事件毒消息：userId=%s conv=%s seq=%d err=%v",
			e.UserID, e.ConversationID, e.LastReadSeq, err))
	}

	conv, err := h.conversationRepository.FindConversationByID(ctx, e.ConversationID)
	if err != nil {
		return err
	}
	if conv == nil {
		return eventport.NonRetryable(fmt.Errorf("已读事件会话不存在：conv=%s", e.ConversationID))
	}

	latestSeq, err := h.conversationRepository.GetConversationSeq(ctx, e.ConversationID)
	if err != nil {
		return err
	}
	if e.LastReadSeq > latestSeq {
		return eventport.NonRetryable(fmt.Errorf("已读事件 seq 越界：conv=%s seq=%d latest=%d",
			e.ConversationID, e.LastReadSeq, latestSeq))
	}

	eventID := readEventID(e)
	hash := fmt.Sprintf("%s:%d", e.ConversationID, e.LastReadSeq)

	var peerID string
	if conv.ConvType == domainconversation.PrivateChat {
		switch e.UserID {
		case conv.UserID1:
			peerID = conv.UserID2
		case conv.UserID2:
			peerID = conv.UserID1
		}
	}

	var notify bool
	err = h.txManager.WithinTransaction(ctx, func(tx any) error {
		inboxTx := h.inbox.WithTx(tx)

		existing, err := inboxTx.FindByEventIDs(ctx, eventport.KafkaEventReadReceipt, []string{eventID})
		if err != nil {
			return err
		}
		old, found := existing[eventID]
		switch {
		case found && old == hash:
			return nil // duplicate：合法重投
		case found && old != hash:
			// 两次请求不一致
			return eventport.NonRetryable(fmt.Errorf("已读事件 inbox 冲突：eventID=%s old=%s new=%s",
				eventID, old, hash))
		}

		userConvRepo := h.userConversationRepository.WithTx(tx)
		if _, err := userConvRepo.FindUserConversationByUserIDAndConversationID(ctx, e.UserID, e.ConversationID); err != nil {
			if errors.Is(err, domainconversation.ErrConversationNotCreated) {
				return eventport.NonRetryable(fmt.Errorf("已读事件用户不在会话中：user=%s conv=%s", e.UserID, e.ConversationID))
			}
			return err
		}
		if err := userConvRepo.UpdateReadSeqBatch(ctx,
			[]domainconversation.ReadSeqUpdate{{
				UserID: e.UserID, ConversationID: e.ConversationID, LastReadSeq: e.LastReadSeq,
			}}); err != nil {
			return err
		}
		if err := inboxTx.CreateBatch(ctx, []inboxport.CreateRequest{{
			EventType: eventport.KafkaEventReadReceipt, EventID: eventID, RequestHash: hash,
		}}); err != nil {
			return err
		}
		// 只给私聊推回执：群聊已读仅用于水位/未读数，逐个推会造成广播风暴且前端不展示。
		notify = conv.ConvType == domainconversation.PrivateChat && peerID != ""
		return nil
	})
	if err != nil {
		return err
	}

	if notify && h.userDelivery != nil {
		ev := eventport.MessageReadNoticeEvent{
			UserID:         e.UserID,
			ConversationID: e.ConversationID,
			LastReadSeq:    e.LastReadSeq,
			ConvType:       conv.ConvType,
		}
		if err := h.userDelivery.DeliverMessageReadNotice(peerID, ev); err != nil {
			log.Printf("已读回执推送失败：recipient=%s reader=%s conv=%s seq=%d err=%v",
				peerID, e.UserID, e.ConversationID, e.LastReadSeq, err)
		}
	}
	return nil
}

func readEventID(e eventport.ReadReceiptEvent) string {
	return fmt.Sprintf("%s:%s:%d", e.UserID, e.ConversationID, e.LastReadSeq)
}

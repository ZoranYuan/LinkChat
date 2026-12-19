package read

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	eventport "IM_backend/core/application/ports/events"
	inboxport "IM_backend/core/application/ports/inbox"
	realtimeport "IM_backend/core/application/ports/realtime"
	"IM_backend/core/application/ports/transaction"
	domainconversation "IM_backend/core/domain/conversation"
	"IM_backend/core/infra/mq/kafka"
	"github.com/IBM/sarama"
)

// ─────────────────────────────────────────────────────────────────────────────
// ReadReceiptHandler：消费 message.read.receipt，逐条处理。
// 无效回执返回 NonRetryable，由 Consumer 记录并跳过。
// 瞬时故障退避重试，耗尽后保留未完成进度等待重投。
// ─────────────────────────────────────────────────────────────────────────────

type ReadReceiptHandler struct {
	inbox                      inboxport.InboxRepository
	txManager                  transaction.Manager
	conversationRepository     domainconversation.ConversationRepository
	userConversationRepository domainconversation.UserConversationRepository
	userDelivery               realtimeport.UserDelivery
}

func NewReadReceiptHandler(
	inbox inboxport.InboxRepository,
	txManager transaction.Manager,
	conversationRepository domainconversation.ConversationRepository,
	userConversationRepository domainconversation.UserConversationRepository,
	userDelivery realtimeport.UserDelivery,
) *ReadReceiptHandler {
	return &ReadReceiptHandler{
		inbox:                      inbox,
		txManager:                  txManager,
		conversationRepository:     conversationRepository,
		userConversationRepository: userConversationRepository,
		userDelivery:               userDelivery,
	}
}

// Handle 处理一条已读事件。约定：成功返回 nil，失败返回 error。
func (h *ReadReceiptHandler) Handle(ctx context.Context, record *sarama.ConsumerMessage) error {
	var e eventport.ReadReceiptEvent
	if err := json.Unmarshal(record.Value, &e); err != nil ||
		e.UserID == "" || e.ConversationID == "" || e.LastReadSeq <= 0 {
		return eventport.NonRetryable(fmt.Errorf("已读事件毒消息：userId=%s conv=%s seq=%d err=%v",
			e.UserID, e.ConversationID, e.LastReadSeq, err))
	}

	headers, ok := kafka.ParseHeaders(record, e.UserID, eventport.KafkaEventReadReceipt)
	if !ok || headers.EventID != e.EventID() {
		return eventport.NonRetryable(fmt.Errorf("已读事件头无效：conv=%s", e.ConversationID))
	}

	latestSeq, err := h.conversationRepository.GetConversationSeq(ctx, e.ConversationID)
	if errors.Is(err, domainconversation.ErrConversationNotCreated) {
		return eventport.NonRetryable(err)
	}
	if err != nil {
		return err
	}
	if e.LastReadSeq > latestSeq {
		return eventport.NonRetryable(fmt.Errorf("已读事件 seq 越界：conv=%s seq=%d latest=%d",
			e.ConversationID, e.LastReadSeq, latestSeq))
	}

	eventID := headers.EventID
	hash := fmt.Sprintf("%s:%d", e.ConversationID, e.LastReadSeq)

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
		notify = headers.Route.ConvType == domainconversation.PrivateChat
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
			ConvType:       headers.Route.ConvType,
		}
		if err := h.userDelivery.DeliverMessageReadNotice(headers.Route.ReceiverID, ev); err != nil {
			log.Printf("已读回执推送失败：recipient=%s reader=%s conv=%s seq=%d err=%v",
				headers.Route.ReceiverID, e.UserID, e.ConversationID, e.LastReadSeq, err)
		}
	}
	return nil
}

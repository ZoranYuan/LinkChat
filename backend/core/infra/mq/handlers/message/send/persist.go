package send

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"

	"IM_backend/configs"
	conversationapp "IM_backend/core/application/conversation"
	groupapp "IM_backend/core/application/group"
	"IM_backend/core/application/message"
	filecache "IM_backend/core/application/ports/cache/file"
	groupcache "IM_backend/core/application/ports/cache/group"
	messagecacheport "IM_backend/core/application/ports/cache/message"
	eventport "IM_backend/core/application/ports/events"
	idport "IM_backend/core/application/ports/id"
	inboxport "IM_backend/core/application/ports/inbox"
	"IM_backend/core/application/ports/transaction"
	domainconversation "IM_backend/core/domain/conversation"
	domainfile "IM_backend/core/domain/file"
	domainmessage "IM_backend/core/domain/message"
	messagecache "IM_backend/core/infra/cache/message"
	"IM_backend/core/infra/metrics"
	"IM_backend/core/infra/mq/handlers"
	"IM_backend/core/infra/mq/kafka"
)

type MessageHandler struct {
	messageCache                 messagecacheport.MessageCache
	delivery                     *handlers.MessageDelivery
	inbox                        inboxport.InboxRepository
	txManager                    transaction.Manager
	config                       configs.Config
	conversationApplication      *conversationapp.ConversationApplication
	conversationRepository       domainconversation.ConversationRepository
	messageRepository            domainmessage.MessageRepository
	userConversationRepository   domainconversation.UserConversationRepository
	fileRepository               domainfile.FileRepository
	fileCache                    filecache.FileCache
	messageAttachmentsRepository domainmessage.MessageAttachmentRepository
	messageStickerRepository     domainmessage.MessageStickerRepository
	idGenerator                  idport.Generator
	groupCache                   groupcache.GroupCache
	groupApplication             *groupapp.GroupApplication
	producer                     eventport.Publisher
}

func NewMessageHandler(

	inbox inboxport.InboxRepository,
	txManager transaction.Manager,
	config configs.Config,
	conversationApplication *conversationapp.ConversationApplication,
	conversationRepository domainconversation.ConversationRepository,
	messageRepository domainmessage.MessageRepository,
	userConversationRepository domainconversation.UserConversationRepository,
	fileRepository domainfile.FileRepository,
	fileCache filecache.FileCache,
	messageAttachmentsRepository domainmessage.MessageAttachmentRepository,
	messageStickerRepository domainmessage.MessageStickerRepository,
	idGenerator idport.Generator,
	groupCache groupcache.GroupCache,
	groupApplication *groupapp.GroupApplication,
	delivery *handlers.MessageDelivery,
	messageCache messagecacheport.MessageCache,
	producer eventport.Publisher,
) *MessageHandler {
	m := &MessageHandler{
		delivery:     delivery,
		messageCache: messageCache,
		inbox:        inbox, txManager: txManager, config: config,
		conversationApplication: conversationApplication, conversationRepository: conversationRepository,
		messageRepository: messageRepository, userConversationRepository: userConversationRepository,
		fileRepository: fileRepository, fileCache: fileCache,
		messageAttachmentsRepository: messageAttachmentsRepository, messageStickerRepository: messageStickerRepository,
		idGenerator: idGenerator,
		groupCache:  groupCache, groupApplication: groupApplication,
		producer: producer,
	}

	return m
}

func (m *MessageHandler) ConsumePartition(ctx context.Context, in <-chan *sarama.ConsumerMessage, mark func(int64)) error {
	config := m.config
	batchSize := config.Kafka.Consumer.Batch.Size
	if batchSize <= 0 {
		batchSize = 500
	}
	flushInterval := time.Duration(config.Kafka.Consumer.Batch.FlushIntervalMs) * time.Millisecond
	if flushInterval <= 0 {
		flushInterval = 100 * time.Millisecond
	}
	b := newBatchAggregator(ctx, batchSize, flushInterval, m.flushBatch)
	return b.run(in, mark, func(r *sarama.ConsumerMessage) string { return string(r.Key) })
}

type pendingPublish struct {
	route   eventport.MessageRoute
	topic   string
	key     string
	payload any
}

func (m *MessageHandler) buildResendPending(
	ctx context.Context, dto *message.SendMessageDTO, cid, hash, convID string, route eventport.MessageRoute,
) ([]pendingPublish, error) {
	msg, err := m.messageRepository.FindMessageBySenderIDAndClientMsgID(ctx, dto.SenderID, cid)
	if err != nil {
		return nil, err
	}
	if msg == nil {
		return nil, fmt.Errorf("inbox 已完成但消息不存在：%s", cid)
	}

	entry := messagecache.DedupEntry{
		SenderID:    dto.SenderID,
		MessageID:   msg.MessageID,
		RequestHash: hash,
		Status:      messagecache.StatusCompleted,
		SendTime:    msg.SendTime,
		Seq:         msg.Seq,
		StickerID:   dto.StickerID,
		PackID:      dto.PackID,
	}

	if msg.Type != domainmessage.Text && msg.Type != domainmessage.Sticker {
		atts, err := m.messageAttachmentsRepository.BatchGetByMessageIDs(ctx, []string{msg.MessageID}, false)
		if err != nil {
			return nil, err
		}
		if a := atts[msg.MessageID]; a != nil {
			entry.AttachmentID = a.AttachmentID
		}
	}

	// 幂等哈希不含会话 ID。同一客户端 ID 跨会话重用时，禁止拿新路由补发旧正文。
	if msg.ConversationID != convID || msg.SenderID != dto.SenderID {
		return nil, nil
	}
	out := []pendingPublish{{route: route, topic: m.config.Kafka.Topics.MessageSendCache, key: cid, payload: entry}}
	// 上次事务可能已提交而批量发布 只成功一部分，使用已入库的消息 ID 和序号补投。
	if msg.Status == domainmessage.Normal {
		out = append(out, pendingPublish{route: route, topic: m.config.Kafka.Topics.MessageSendPush, key: msg.MessageID, payload: transferPayload{
			MessageID: msg.MessageID, ConvID: msg.ConversationID, SenderID: msg.SenderID, Seq: msg.Seq,
			Type: int(msg.Type), Content: msg.Content, SendTime: msg.SendTime, AttachmentID: entry.AttachmentID,
			ClientMsgID: cid, StickerID: dto.StickerID, PackID: dto.PackID,
		}})
	}
	return out, nil
}

func (m *MessageHandler) flushBatch(ctx context.Context, convID string, items []*batchItem) error {

	var validItems []*batchItem

	for _, item := range items {
		var probe message.SendMessageDTO
		if err := json.Unmarshal(item.Record.Value, &probe); err != nil {
			log.Printf("毒消息跳过：topic=%s partition=%d offset=%d err=%v",
				item.Record.Topic, item.Record.Partition, item.Record.Offset, err)
			continue
		}
		headers, ok := kafka.ParseHeaders(item.Record, probe.SenderID, eventport.KafkaEventMessageSend)
		if !ok {
			log.Printf("跳过无效入库事件头 partition=%d offset=%d", item.Record.Partition, item.Record.Offset)
			continue
		}
		item.Headers = headers
		validItems = append(validItems, item)
	}

	if len(validItems) == 0 {
		return nil
	}

	return m.persistItems(ctx, convID, validItems, true)
}

// 逐条降级复用相同的事务和附件校验，避免批量失败后写出没有附件的消息。
func (m *MessageHandler) persistItems(ctx context.Context, convID string, validItems []*batchItem, allowFallback bool) error {
	ids := make([]string, len(validItems))
	hashOf := make(map[string]string, len(validItems))

	for i, item := range validItems {
		ids[i] = item.Headers.EventID
		sum := sha256.Sum256(item.Record.Value)
		hashOf[ids[i]] = hex.EncodeToString(sum[:])
	}

	// 事务内收集待投递和待回填缓存，事务提交后统一发
	var pending []pendingPublish
	var duplicates []*batchItem
	var conflicts []*batchItem

	txStartedAt := time.Now()
	err := m.txManager.WithinTransaction(ctx, func(tx any) error {
		inboxTx := m.inbox.WithTx(tx)
		existing, err := inboxTx.FindByEventIDs(ctx, eventport.KafkaEventMessageSend, ids)
		if err != nil {
			return err
		}

		fresh := make([]*batchItem, 0, len(validItems))
		for _, item := range validItems {
			id := item.Headers.EventID
			switch old, found := existing[id]; {
			case !found:
				fresh = append(fresh, item)
			case old == hashOf[id]:
				// duplicate：合法重投，跳过
				duplicates = append(duplicates, item)
			default:
				// conflict：内容不一致，跳过
				conflicts = append(conflicts, item)
			}
		}

		if len(fresh) == 0 {
			return nil
		}

		reqs := make([]inboxport.CreateRequest, 0, len(fresh))
		for _, item := range fresh {
			id := item.Headers.EventID
			reqs = append(reqs, inboxport.CreateRequest{
				EventType: eventport.KafkaEventMessageSend, EventID: id, RequestHash: hashOf[id],
			})
		}
		if err := inboxTx.CreateBatch(ctx, reqs); err != nil {
			return err
		}

		dtos := make([]message.SendMessageDTO, len(fresh))
		now := time.Now().UnixMilli()
		expireAt := now + m.config.Message.AttachmentTTLSeconds*1000
		messages := make([]*domainmessage.Message, 0, len(fresh))
		attachments := make([]*domainmessage.MessageAttachment, 0, len(fresh))
		stickers := make([]*domainmessage.MessageSticker, 0, len(fresh))
		attachmentIDs := make([]string, len(fresh))

		for i, item := range fresh {
			if err := json.Unmarshal(item.Record.Value, &dtos[i]); err != nil {
				return err
			}

			dto := &dtos[i]

			mid, err := m.idGenerator.Generate()
			if err != nil {
				return err
			}
			msg := domainmessage.NewMessage(mid, convID, dto.SenderID, 0,
				domainmessage.MessageType(dto.Type), dto.Content)
			// 消息的 event_id 就是 clientMsgID
			cid := item.Headers.EventID
			msg.ClientMsgID = &cid
			messages = append(messages, msg)

			// 收集媒体消息
			switch msg.Type {
			case domainmessage.Image, domainmessage.Video, domainmessage.File:
				aid, err := m.idGenerator.Generate()
				if err != nil {
					return err
				}
				attachmentIDs[i] = aid
				attachments = append(attachments, domainmessage.NewMessageAttachment(
					aid, mid, convID, dto.FileID, expireAt, now))
			case domainmessage.Sticker:
				stickers = append(stickers, domainmessage.NewMessageSticker(
					mid, dto.StickerID, dto.PackID, 0, 0))
			}
		}

		// 预分配 seq、消息入库
		firstSeq, err := m.conversationRepository.WithTx(tx).ReserveSequenceRange(
			ctx, convID, len(messages), messages[len(messages)-1].MessageID)
		if err != nil {
			return err
		}

		// 构建用户已读水位
		readSeq := make(map[string]int64, len(fresh))

		for i, msg := range messages {
			dto := &dtos[i]
			msg.Seq = firstSeq + int64(i)
			if msg.Seq > readSeq[msg.SenderID] {
				readSeq[msg.SenderID] = msg.Seq
			}

			cid := fresh[i].Headers.EventID
			route := fresh[i].Headers.Route

			pending = append(pending,
				pendingPublish{
					route: route,
					topic: m.config.Kafka.Topics.MessageSendCache,
					key:   cid,
					payload: messagecache.DedupEntry{
						SenderID:     dto.SenderID,
						MessageID:    msg.MessageID,
						RequestHash:  hashOf[cid],
						Status:       messagecache.StatusCompleted,
						SendTime:     msg.SendTime,
						Seq:          msg.Seq,
						AttachmentID: attachmentIDs[i],
						StickerID:    dto.StickerID,
						PackID:       dto.PackID,
					},
				},
				pendingPublish{
					route: route,
					topic: m.config.Kafka.Topics.MessageSendPush,
					key:   msg.MessageID,
					payload: transferPayload{
						MessageID:    msg.MessageID,
						ConvID:       convID,
						SenderID:     dto.SenderID,
						Seq:          msg.Seq,
						Type:         dto.Type,
						Content:      dto.Content,
						SendTime:     msg.SendTime,
						AttachmentID: attachmentIDs[i],
						ClientMsgID:  cid,
						StickerID:    dto.StickerID,
						PackID:       dto.PackID,
					},
				},
			)
		}
		if err := m.messageRepository.WithTx(tx).CreateNewMessages(ctx, messages); err != nil {
			return err
		}
		// 批量共享锁持有到提交，和孤儿清理的状态更新互斥。
		if len(attachments) > 0 {
			seen := make(map[string]bool, len(attachments))
			ids := make([]string, 0, len(attachments))
			for _, att := range attachments {
				if !seen[att.FileID] {
					ids = append(ids, att.FileID)
					seen[att.FileID] = true
				}
			}
			ok, err := m.fileRepository.WithTx(tx).LockUploaded(ctx, ids...)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("附件文件已失效")
			}
		}
		if err := m.messageAttachmentsRepository.WithTx(tx).CreateBatch(ctx, attachments); err != nil {
			return err
		}
		if err := m.messageStickerRepository.WithTx(tx).CreateBatch(ctx, stickers); err != nil {
			return err
		}

		updates := make([]domainconversation.ReadSeqUpdate, 0, len(readSeq))
		for uid, seq := range readSeq {
			updates = append(updates, domainconversation.ReadSeqUpdate{
				UserID: uid, ConversationID: convID, LastReadSeq: seq,
			})
		}

		return m.userConversationRepository.WithTx(tx).UpdateReadSeqBatch(ctx, updates)
	})
	metrics.ObserveKafkaDBTransaction("flush_batch", len(validItems), txStartedAt, err)
	if err != nil {
		if !allowFallback || len(validItems) == 1 || ctx.Err() != nil {
			return err
		}
		log.Printf("批落库失败，逐条降级：conv=%s n=%d err=%v", convID, len(validItems), err)
		for _, item := range validItems {
			if err := m.persistItems(ctx, convID, []*batchItem{item}, false); err != nil {
				return err
			}
		}
		return nil
	}

	// 处理冲突， 直接告警，不能影响数据库已经成功的状态，后续可以进一步处理，比如设置一些防御的 redis 缓存
	for _, item := range conflicts {
		log.Printf("消息内容冲突，跳过：clientMsgID=%s topic=%s offset=%d",
			item.Headers.EventID, item.Record.Topic, item.Record.Offset)
	}

	// 处理重复
	for _, item := range duplicates {
		var dto message.SendMessageDTO
		if err := json.Unmarshal(item.Record.Value, &dto); err != nil {
			return err
		}
		cid := item.Headers.EventID
		extra, err := m.buildResendPending(ctx, &dto, cid, hashOf[cid], convID, item.Headers.Route)
		if err != nil {
			log.Printf("duplicate 回填失败：clientMsgID=%s err=%v", cid, err)
			return err
		}
		pending = append(pending, extra...)
	}

	publishStartedAt := time.Now()

	emsgs := make([]eventport.PublishMessage, 0, len(pending))
	for _, p := range pending {
		body, err := json.Marshal(p.payload)
		if err != nil {
			log.Printf("序列化投递失败：topic=%s key=%s err=%v", p.topic, p.key, err)
			return err
		}
		emsgs = append(emsgs, eventport.PublishMessage{
			Route:        p.route,
			Topic:        p.topic,
			EventType:    eventport.KafkaEventMessageSend,
			EventID:      p.key,
			PartitionKey: p.key,
			Payload:      body,
		})
	}

	if err := m.producer.Publish(ctx, emsgs...); err != nil {
		log.Printf("批量投递失败：n=%d err=%v", len(emsgs), err)
		return err
	}

	metrics.KafkaPublishBatchDuration.Observe(time.Since(publishStartedAt).Seconds())
	metrics.KafkaPublishBatchMessages.Observe(float64(len(pending)))

	return nil
}

package send

import (
	"context"
	"encoding/json"
	"log"
	"strconv"
	"time"

	"github.com/IBM/sarama"

	"IM_backend/configs"
	eventport "IM_backend/core/application/ports/events"
	messagecache "IM_backend/core/infra/cache/message"
	"IM_backend/core/infra/mq/kafka"
)

type backfillStore interface {
	ApplyBackfill(context.Context, []messagecache.DedupWrite, map[string]*messagecache.ActivityBatch, configs.Config) error
}

type MessageRedisFillHandler struct {
	messageCache backfillStore
	onlineCount  func(string) int
	config       configs.Config
}

func NewMessageRedisFillHandler(cache backfillStore, cfg configs.Config, onlineCount func(string) int) *MessageRedisFillHandler {
	return &MessageRedisFillHandler{
		messageCache: cache,
		config:       cfg,
		onlineCount:  onlineCount,
	}
}

func (h *MessageRedisFillHandler) ConsumePartition(ctx context.Context, in <-chan *sarama.ConsumerMessage, mark func(int64)) error {
	b := newBatchAggregator(
		ctx,
		200,
		20*time.Millisecond,
		h.flushBatch,
	)

	return b.run(
		in,
		mark,
		func(r *sarama.ConsumerMessage) string { return strconv.Itoa(int(r.Partition)) },
	)
}

func (h *MessageRedisFillHandler) flushBatch(ctx context.Context, _ string, items []*batchItem) error {
	writes := make([]messagecache.DedupWrite, 0, len(items))
	groups := make(map[string]*messagecache.ActivityBatch)
	for _, item := range items {
		r := item.Record
		var entry messagecache.DedupEntry
		if err := json.Unmarshal(r.Value, &entry); err != nil {
			log.Printf("跳过无效回填事件 partition=%d offset=%d err=%v", r.Partition, r.Offset, err)
			continue
		}
		headers, ok := kafka.ParseHeaders(r, entry.SenderID, eventport.KafkaEventMessageSend)
		if !ok {
			log.Printf("跳过无效回填事件头 partition=%d offset=%d", r.Partition, r.Offset)
			continue
		}
		key := messagecache.MessageDedupKey(entry.SenderID, headers.EventID)
		writes = append(writes, messagecache.DedupWrite{
			Key:   key,
			Entry: entry,
		})
		id := headers.Route.GroupID()
		if id == "" || entry.Status != messagecache.StatusCompleted || entry.MessageID == "" {
			continue
		}
		g := groups[id]
		if g == nil {
			g = &messagecache.ActivityBatch{
				// 当前群聊的在线人数，据此来计算活跃度
				Online: h.onlineCount(id),
			}
			groups[id] = g
		}
		g.Count++
	}
	if len(writes) == 0 {
		return nil
	}
	return h.messageCache.ApplyBackfill(ctx, writes, groups, h.config)
}

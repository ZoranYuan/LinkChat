package send

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/IBM/sarama"

	"IM_backend/configs"
	app "IM_backend/core/application/message"
	eventport "IM_backend/core/application/ports/events"
	conv "IM_backend/core/domain/conversation"
	domain "IM_backend/core/domain/message"
	cache "IM_backend/core/infra/cache/message"
)

func testHeaders(eventID, groupID string) []*sarama.RecordHeader {
	kind, receiver := conv.PrivateChat, "peer"
	if groupID != "" {
		kind, receiver = conv.GroupChat, groupID
	}
	return []*sarama.RecordHeader{
		{Key: []byte(eventport.EventTypeHeader), Value: []byte(eventport.KafkaEventMessageSend)},
		{Key: []byte(eventport.EventIDHeader), Value: []byte(eventID)},
		{Key: []byte(eventport.ConversationTypeHeader), Value: []byte(strconv.Itoa(int(kind)))},
		{Key: []byte(eventport.ReceiverIDHeader), Value: []byte(receiver)},
	}
}

func records(keys ...string) chan *sarama.ConsumerMessage {
	ch := make(chan *sarama.ConsumerMessage, len(keys))
	for i, k := range keys {
		ch <- &sarama.ConsumerMessage{Offset: int64(10 + 2*i), Key: []byte(k), Headers: testHeaders(k, ""), Value: []byte(`{"senderId":"s","seq":` + strconv.Itoa(i+1) + `}`)}
	}
	close(ch)
	return ch
}

type fillCache struct {
	groups map[string]*cache.ActivityBatch
	sizes  []int
	seqs   []int64
	fail   bool
}

func (p *fillCache) ApplyBackfill(ctx context.Context, m []cache.DedupWrite, groups map[string]*cache.ActivityBatch, _ configs.Config) error {
	p.sizes = append(p.sizes, len(m))
	if p.fail {
		return errors.New("redis unavailable")
	}
	p.groups = groups
	for _, w := range m {
		if w.Key == cache.MessageDedupKey("s", "a") {
			p.seqs = append(p.seqs, w.Entry.Seq)
		}
	}
	return nil
}

func TestBackfillBoundaryAndTail(t *testing.T) {
	keys := make([]string, 401)
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	p := &fillCache{}
	h := NewMessageRedisFillHandler(p, configs.Config{}, nil)
	var last int64
	err := h.ConsumePartition(context.Background(), records(keys...), func(n int64) { last = n })
	if err != nil || last != 811 || !reflect.DeepEqual(p.sizes, []int{200, 200, 1}) {
		t.Fatal(err, last, p.sizes)
	}
}

func TestBackfillFailureReplayAndRepeatedKey(t *testing.T) {
	p := &fillCache{fail: true}
	h := NewMessageRedisFillHandler(p, configs.Config{}, nil)
	var last int64
	run := func() error {
		return h.ConsumePartition(context.Background(), records("a", "b", "a"), func(n int64) { last = n })
	}
	if run() == nil || last != 0 {
		t.Fatal("failed batch advanced offset")
	}
	p.fail = false
	if err := run(); err != nil || last != 15 || !reflect.DeepEqual(p.seqs, []int64{1, 3}) {
		t.Fatal(err, last, p.seqs)
	}
}

func TestBackfillTimer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ch := make(chan *sarama.ConsumerMessage, 1)
	ch <- <-records("a")
	h := NewMessageRedisFillHandler(&fillCache{}, configs.Config{}, nil)
	start := time.Now()
	err := h.ConsumePartition(ctx, ch, func(int64) { close(ch) })
	if err != nil || time.Since(start) < 20*time.Millisecond {
		t.Fatal(err)
	}
}

func TestPartitionDoesNotCrossGap(t *testing.T) {
	var marks []int64
	b := newBatchAggregator(context.Background(), 2, time.Hour, func(_ context.Context, k string, _ []*batchItem) error {
		if k == "cold" {
			return errors.New("failed")
		}
		return nil
	})
	err := b.run(records("cold", "hot", "hot"), func(n int64) { marks = append(marks, n) }, func(r *sarama.ConsumerMessage) string { return string(r.Key) })
	if err == nil || len(marks) != 0 {
		t.Fatal(err, marks)
	}
}

func TestCancelDuringFlush(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := newBatchAggregator(ctx, 1, time.Hour, func(context.Context, string, []*batchItem) error { cancel(); return nil })
	err := b.run(records("a"), func(int64) { t.Fatal("marked cancelled claim") }, func(*sarama.ConsumerMessage) string { return "a" })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

type replayRepo struct{ domain.MessageRepository }

func (replayRepo) FindMessageBySenderIDAndClientMsgID(context.Context, string, string) (*domain.Message, error) {
	return &domain.Message{MessageID: "m1", ConversationID: "c", SenderID: "s", Seq: 17, Type: domain.Text, Status: domain.Normal, Content: "saved"}, nil
}
func TestReplayUsesPersistedIdentity(t *testing.T) {
	h := MessageHandler{messageRepository: replayRepo{}}
	h.config.Kafka.Topics.MessageSendCache = "cache"
	h.config.Kafka.Topics.MessageSendPush = "push"
	route := eventport.MessageRoute{ConvType: conv.GroupChat, ReceiverID: "g"}
	events, err := h.buildResendPending(context.Background(), &app.SendMessageDTO{SenderID: "s"}, "client", "hash", "c", route)
	if err != nil || len(events) != 2 || events[0].route != route || events[1].route != route || events[0].topic != "cache" || events[1].topic != "push" || events[1].key != "m1" {
		t.Fatal(err, events)
	}
	p := events[1].payload.(transferPayload)
	if p.Seq != 17 || p.MessageID != "m1" || p.ConvID != "c" || p.Content != "saved" {
		t.Fatal(p)
	}
}

func TestBackfillGroups(t *testing.T) {
	p := &fillCache{}
	calls := 0
	h := NewMessageRedisFillHandler(p, configs.Config{}, func(id string) int { calls++; return 7 })
	ch := make(chan *sarama.ConsumerMessage, 4)
	for i, id := range []string{"g", "h", "g", ""} {
		r := &sarama.ConsumerMessage{Key: []byte("k"), Offset: int64(i), Value: []byte(`{"senderId":"s","messageId":"` + strconv.Itoa(i) + `","status":"completed"}`)}
		r.Headers = testHeaders("k", id)
		ch <- r
	}
	close(ch)
	if err := h.ConsumePartition(context.Background(), ch, func(int64) {}); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || len(p.groups) != 2 || p.groups["g"].Online != 7 || p.groups["g"].Count != 2 || p.groups["h"].Count != 1 || !reflect.DeepEqual(p.sizes, []int{4}) {
		t.Fatal(p.groups, p.sizes, calls)
	}
}

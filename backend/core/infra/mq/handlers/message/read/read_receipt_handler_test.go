package read

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/IBM/sarama"

	"IM_backend/core/application/ports/events"
	"IM_backend/core/application/ports/inbox"
	"IM_backend/core/application/ports/realtime"
	conv "IM_backend/core/domain/conversation"
	"IM_backend/core/infra/mq/kafka"
)

type receiptStore struct {
	conv.ConversationRepository
	realtime.UserDelivery
	latest     int64
	recipients []string
}

func (s *receiptStore) GetConversationSeq(context.Context, string) (int64, error) {
	return s.latest, nil
}
func (s *receiptStore) WithinTransaction(_ context.Context, fn func(any) error) error { return fn(nil) }
func (s *receiptStore) DeliverMessageReadNotice(to string, _ events.MessageReadNoticeEvent) error {
	s.recipients = append(s.recipients, to)
	return nil
}

type receiptInbox struct {
	inbox.InboxRepository
	seen map[string]string
}

func (i *receiptInbox) WithTx(any) inbox.InboxRepository { return i }
func (i *receiptInbox) FindByEventIDs(context.Context, string, []string) (map[string]string, error) {
	return i.seen, nil
}
func (i *receiptInbox) CreateBatch(_ context.Context, rows []inbox.CreateRequest) error {
	i.seen[rows[0].EventID] = rows[0].RequestHash
	return nil
}

type receiptMembers struct {
	conv.UserConversationRepository
	updates []conv.ReadSeqUpdate
	missing bool
}

func (m *receiptMembers) WithTx(any) conv.UserConversationRepository { return m }
func (m *receiptMembers) FindUserConversationByUserIDAndConversationID(context.Context, string, string) (*conv.UserConversation, error) {
	if m.missing {
		return nil, conv.ErrConversationNotCreated
	}
	return &conv.UserConversation{}, nil
}
func (m *receiptMembers) UpdateReadSeqBatch(_ context.Context, updates []conv.ReadSeqUpdate) error {
	m.updates = append(m.updates, updates...)
	return nil
}

func TestReadReceiptRoute(t *testing.T) {
	for _, tc := range []struct {
		name     string
		kind     conv.ConvType
		receiver string
	}{
		{"private", conv.PrivateChat, "peer"},
		{"group", conv.GroupChat, "group"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := &receiptStore{latest: 7}
			box := &receiptInbox{seen: map[string]string{}}
			members := &receiptMembers{}
			handler := NewReadReceiptHandler(box, store, store, members, store)
			e := events.ReadReceiptEvent{UserID: "reader", ConversationID: "c", LastReadSeq: 7}
			body, err := json.Marshal(e)
			if err != nil {
				t.Fatal(err)
			}
			headers, err := kafka.BuildHeaders(events.PublishMessage{
				EventType: events.KafkaEventReadReceipt, EventID: e.EventID(),
				Route: events.MessageRoute{ConvType: tc.kind, ReceiverID: tc.receiver},
			})
			if err != nil {
				t.Fatal(err)
			}
			record := &sarama.ConsumerMessage{Value: body}
			for i := range headers {
				record.Headers = append(record.Headers, &headers[i])
			}
			reject := func() {
				t.Helper()
				if err := handler.Handle(ctx, record); !events.IsNonRetryable(err) || len(box.seen)+len(members.updates)+len(store.recipients) != 0 {
					t.Fatalf("invalid receipt: %v", err)
				}
			}
			headers[0].Value = []byte(events.KafkaEventMessageSend)
			reject()
			headers[0].Value = []byte(events.KafkaEventReadReceipt)
			headers[1].Value = []byte("wrong")
			reject()
			headers[1].Value = []byte(e.EventID())
			store.latest = 6
			reject()
			store.latest = 7
			members.missing = true
			reject()
			members.missing = false
			for i := 0; i < 2; i++ {
				if err := handler.Handle(ctx, record); err != nil {
					t.Fatal(err)
				}
			}
			if box.seen["reader:c:7"] != "c:7" || len(members.updates) != 1 || members.updates[0].LastReadSeq != 7 {
				t.Fatal(box.seen, members.updates)
			}
			if tc.kind == conv.PrivateChat {
				if len(store.recipients) != 1 || store.recipients[0] != "peer" {
					t.Fatal(store.recipients)
				}
			} else if len(store.recipients) != 0 {
				t.Fatal(store.recipients)
			}
		})
	}
}

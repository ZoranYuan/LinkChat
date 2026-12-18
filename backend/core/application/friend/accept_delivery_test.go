package friend

import (
	"slices"
	"testing"

	events "IM_backend/core/application/ports/events"
	"IM_backend/core/application/ports/realtime"
	domainfriend "IM_backend/core/domain/friend"
	domainmessage "IM_backend/core/domain/message"
)

type acceptanceDelivery struct {
	realtime.UserDelivery
	calls []string
}

func (d *acceptanceDelivery) DeliverConversationCreated(user string, event events.ConversationCreatedEvent) error {
	d.calls = append(d.calls, "created:"+user+":"+event.ConversationID)
	return nil
}
func (d *acceptanceDelivery) DeliverMessageToUser(user string, event events.MessagePushEvent) error {
	d.calls = append(d.calls, "push:"+user+":"+event.MessageID)
	return nil
}

func TestAcceptedRequestNotifiesOnlyApplicant(t *testing.T) {
	delivery := &acceptanceDelivery{}
	app := FriendRequestApplication{userDelivery: delivery}
	record := &domainfriend.FriendRequest{ApplicantUserID: "a", PeerUserID: "b"}
	app.deliverAcceptedRequest(record, "42", []*domainmessage.Message{{MessageID: "1", SenderID: "a"}, {MessageID: "2", SenderID: "b"}})
	want := []string{"created:a:42", "push:a:1", "push:b:1", "push:a:2", "push:b:2"}
	if !slices.Equal(delivery.calls, want) {
		t.Fatalf("got %v, want %v", delivery.calls, want)
	}
}

package conversation

import "testing"

func TestSortConversationItems(t *testing.T) {
	items := []ConversationItemDTO{
		{ConversationID: "99"},
		{ConversationID: "20", LastMessage: &LatestMessageDTO{SendTime: 100}},
		{ConversationID: "10", LastMessage: &LatestMessageDTO{SendTime: 200}},
		{ConversationID: "30", LastMessage: &LatestMessageDTO{SendTime: 100}},
	}
	sortConversationItems(items)
	for i, want := range []string{"10", "30", "20", "99"} {
		if got := items[i].ConversationID; got != want {
			t.Fatalf("item %d: got %s, want %s", i, got, want)
		}
	}
	sortConversationItems(nil)
}

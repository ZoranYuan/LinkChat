package infraconversation

import (
	"context"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"strings"
	"testing"
)

func TestWatermarkSingleTupleQuery(t *testing.T) {
	db, err := gorm.Open(mysql.New(mysql.Config{SkipInitializeWithVersion: true}), &gorm.Config{DisableAutomaticPing: true, DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = db.Callback().Query().After("gorm:query").Register("test:watermark", func(q *gorm.DB) {
		calls++
		sql := q.Statement.SQL.String()
		if !strings.Contains(sql, "(user_id, conversation_id) IN ((?,?),(?,?))") || len(q.Statement.Vars) != 4 {
			t.Fatalf("expected tuple lookup: %s %v", sql, q.Statement.Vars)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	repo := NewUserConversationRepository(db)
	for _, pairs := range []map[string]string{nil, {"11": "2", "12": "3"}} {
		if _, err := repo.ListPeerReadWatermarks(context.Background(), pairs); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Fatalf("query count %d", calls)
	}
}

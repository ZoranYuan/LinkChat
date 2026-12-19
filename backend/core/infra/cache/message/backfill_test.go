package message_test

import (
	"context"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	"IM_backend/configs"
	events "IM_backend/core/application/ports/events"
	"IM_backend/core/infra/cache/group"
	"IM_backend/core/infra/cache/message"
	"github.com/redis/go-redis/v9"
)

// LINKCHAT_TEST_REDIS 指向独立的 Redis 7.4+ 测试实例。
func TestBackfillAndConditionalWarm(t *testing.T) {
	addr := os.Getenv("LINKCHAT_TEST_REDIS")
	if addr == "" {
		t.Skip("set LINKCHAT_TEST_REDIS for Redis integration test")
	}
	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	var cfg configs.Config
	m := &cfg.Message
	m.GroupActivityBucketSeconds = 2
	m.GroupActivityWindowSeconds = 10
	m.GroupActivityKeyTTLSeconds = 30
	m.GroupActivityWarnFanoutWork = 10
	m.GroupActivityActiveFanoutWork = 20
	cfg.Cache.MessageDedup.TTLSeconds = 60
	cfg.Cache.GroupMessages.MaxEntries = 2
	cfg.Cache.GroupMessages.TTLSeconds = 60
	mc := message.NewMessageCache(client)
	gc := group.NewGroupCache(client, cfg)
	for _, tc := range []struct {
		name              string
		online            int
		large, warm, pull bool
		level             string
	}{
		{"normal", 5, false, false, false, "0"},
		{"warn", 10, false, true, false, "1"},
		{"active", 11, false, true, true, "2"},
		{"large", 1, true, true, true, "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := "test-" + strconv.FormatInt(time.Now().UnixNano(), 10)
			activity, recent, dedup := group.ActivateLevelKey(id), group.RecentMessageSeqKey(id), message.MessageDedupKey(id, "client")
			defer client.Del(ctx, activity, recent, dedup)
			ev := events.MessagePushEvent{RecvID: id, ConversationID: id, Seq: 3}
			if !tc.large {
				pull, err := gc.WarmByActivity(ctx, ev, false)
				if err != nil || pull || client.Exists(ctx, recent).Val() != 0 {
					t.Fatal("cold group", pull, err)
				}
			}
			writes := []message.DedupWrite{{Key: dedup, Entry: message.DedupEntry{SenderID: id, Status: message.StatusCompleted, MessageID: "a", RequestHash: "hash", Seq: 3}}}
			groups := map[string]*message.ActivityBatch{id: {Online: tc.online, Count: 1}}
			for i := 0; i < 2; i++ {
				if err := mc.ApplyBackfill(ctx, writes, groups, cfg); err != nil {
					t.Fatal(err)
				}
			}
			if client.HGet(ctx, dedup, "status").Val() != message.StatusCompleted {
				t.Fatal("missing dedup")
			}
			if level, err := client.HGet(ctx, activity, "level").Result(); err != nil || level != tc.level {
				t.Fatal(level, err)
			}
			before := client.HGetAll(ctx, activity).Val()
			// 同一条消息重放两次，热度累计两次，Hash 只保留等级和时间桶。
			total := 0
			for field, value := range before {
				if field == "level" {
					continue
				}
				if _, err := strconv.ParseInt(field, 10, 64); err != nil {
					t.Fatalf("unexpected activity field %q", field)
				}
				n, err := strconv.Atoi(value)
				if err != nil {
					t.Fatal(err)
				}
				total += n
			}
			if total != 2 {
				t.Fatalf("activity count = %d, want 2", total)
			}
			for _, seq := range []int64{3, 2, 4, 4} {
				ev.Seq = seq
				pull, err := gc.WarmByActivity(ctx, ev, tc.large)
				if err != nil || pull != tc.pull {
					t.Fatal(seq, pull, err)
				}
			}
			if !reflect.DeepEqual(before, client.HGetAll(ctx, activity).Val()) {
				t.Fatal("push modified activity")
			}
			scores, err := client.ZRangeWithScores(ctx, recent, 0, -1).Result()
			if err != nil {
				t.Fatal(err)
			}
			if tc.warm {
				if len(scores) != 2 || scores[0].Score != 3 || scores[1].Score != 4 || client.TTL(ctx, recent).Val() <= 0 {
					t.Fatal(scores)
				}
			} else if len(scores) != 0 {
				t.Fatal(scores)
			}
		})
	}
}

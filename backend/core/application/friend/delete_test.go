package friend

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	cache "IM_backend/core/application/ports/cache/friend"
	domain "IM_backend/core/domain/friend"
)

type deleteFixture struct {
	domain.FriendRepository
	events           []string
	dbErr, commitErr error
}

func (f *deleteFixture) WithinTransaction(_ context.Context, run func(any) error) error {
	f.events = append(f.events, "begin")
	if err := run(f); err != nil {
		return err
	}
	if f.commitErr != nil {
		return f.commitErr
	}
	f.events = append(f.events, "commit")
	return nil
}

func (f *deleteFixture) WithTx(tx any) domain.FriendRepository {
	if tx != f {
		panic("unexpected transaction")
	}
	f.events = append(f.events, "bind")
	return f
}

func (f *deleteFixture) DeletePair(_ context.Context, a, b string) error {
	f.events = append(f.events, "db:"+a+":"+b)
	return f.dbErr
}

type deleteCache struct {
	cache.FriendRelationCache // 意外调用 Set 会直接导致测试失败
	f                         *deleteFixture
	done                      chan struct{}
	failures                  int
}

func (c *deleteCache) Delete(ctx context.Context, a, b string) error {
	defer func() { c.done <- struct{}{} }()
	c.f.events = append(c.f.events, "pair:"+a+":"+b)
	if c.failures > 0 {
		c.failures--
		return errors.New("redis unavailable")
	}
	return ctx.Err()
}

func TestDeleteFriend(t *testing.T) {
	dbErr := errors.New("database failure")
	for _, tc := range []struct {
		name       string
		db, commit error
		failures   int
		want       error
		order      []string
	}{
		{"success", nil, nil, 0, nil, []string{"begin", "bind", "db:10:20", "commit", "pair:10:20"}},
		{"rollback", dbErr, nil, 0, dbErr, []string{"begin", "bind", "db:10:20"}},
		{"commit failure", nil, dbErr, 0, dbErr, []string{"begin", "bind", "db:10:20"}},
		{"retry", nil, nil, 1, nil, []string{"begin", "bind", "db:10:20", "commit", "pair:10:20", "pair:10:20"}},
		{"pipeline retry failed", nil, nil, 3, nil, []string{"begin", "bind", "db:10:20", "commit", "pair:10:20", "pair:10:20", "pair:10:20"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &deleteFixture{dbErr: tc.db, commitErr: tc.commit}
			done := make(chan struct{}, 3)
			app := NewFriendApplication(f, nil, f, &deleteCache{done: done, f: f, failures: tc.failures})
			err := app.DeleteFriend(context.Background(), "10", "20")
			for i := 4; i < len(tc.order); i++ {
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Fatal("retry timeout")
				}
			}
			if !errors.Is(err, tc.want) || !slices.Equal(f.events, tc.order) {
				t.Fatalf("err=%v events=%v", err, f.events)
			}
		})
	}
}

func TestDeleteFriendRejectInvalidID(t *testing.T) {
	app := &FriendApplication{}
	for _, id := range []string{"", "10", "010", "+10", "0", "-3", "abc", "9223372036854775808"} {
		if err := app.DeleteFriend(context.Background(), "10", id); !errors.Is(err, ErrInvalidFriendID) {
			t.Errorf("id=%q err=%v", id, err)
		}
	}
}

package shared

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	permission "IM_backend/core/application/ports/cache"
)

func TestPermissionFillResult(t *testing.T) {
	cmd := redis.NewCmd(context.Background())
	cmd.SetVal(int64(0))
	if !errors.Is(CheckFill(cmd), permission.ErrVersionChanged) {
		t.Fatal("accepted rejected fill")
	}
	cmd.SetVal(int64(1))
	if err := CheckFill(cmd); err != nil {
		t.Fatal(err)
	}
	for range 100 {
		if ttl := Jitter(100 * time.Second); ttl < 105*time.Second || ttl > 115*time.Second {
			t.Fatal(ttl)
		}
	}
}

package cache

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

var ErrVersionChanged = errors.New("权限版本已变更，请重试")

// Invalidate 仅在提交后调用。首次同步执行，只有失败才在后台重试。
func Invalidate(ctx context.Context, op string, fn func(context.Context) error, fields ...any) {
	base := context.WithoutCancel(ctx)
	attempt := func(n int) bool {
		c, cancel := context.WithTimeout(base, time.Second)
		defer cancel()
		if err := fn(c); err != nil {
			slog.ErrorContext(c, "权限缓存失效失败", append([]any{"operation", op, "attempt", n, "error", err}, fields...)...)
			return false
		}
		return true
	}
	if attempt(1) {
		return
	}
	go func() {
		for i, delay := range []time.Duration{50 * time.Millisecond, 150 * time.Millisecond} {
			<-time.After(delay)
			if attempt(i + 2) {
				return
			}
		}
	}()
}

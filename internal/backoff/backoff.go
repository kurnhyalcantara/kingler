// Package backoff memuat jeda percobaan ulang yang dapat dibatalkan.
package backoff

import (
	"context"
	"time"
)

type Backoff struct {
	Min  time.Duration
	Max  time.Duration
	next time.Duration
}

// Wait menggandakan jeda setiap dipanggil, dan mengembalikan false bila ctx dibatalkan.
func (b *Backoff) Wait(ctx context.Context) bool {
	delay := max(b.next, b.Min)
	b.next = min(delay*2, b.Max)
	return Sleep(ctx, delay)
}

func (b *Backoff) Reset() { b.next = 0 }

func Sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

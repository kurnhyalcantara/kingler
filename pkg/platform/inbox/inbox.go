// Package inbox membuat consumer event idempoten berdasarkan event_id.
package inbox

import (
	"context"
	_ "embed" // skema standar
	"fmt"

	"github.com/kurnhyalcantara/kingler/pkg/event"
	"github.com/kurnhyalcantara/kingler/pkg/platform/kafka"
	"github.com/kurnhyalcantara/kingler/pkg/platform/postgres"
)

//go:embed schema.sql
var Schema string

// Wrap menjalankan handler dalam satu transaksi dengan pencatatan event_id,
// sehingga event yang gagal tidak tercatat sebagai sudah diproses.
func Wrap(tx *postgres.Transactor, handler kafka.Handler) kafka.Handler {
	return func(ctx context.Context, envelope event.Envelope) error {
		return tx.WithinTx(ctx, func(ctx context.Context) error {
			conn, _ := postgres.TxFromContext(ctx)
			tag, err := conn.Exec(ctx,
				`INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, envelope.EventID)
			if err != nil {
				return fmt.Errorf("inbox: record event: %w", err)
			}
			if tag.RowsAffected() == 0 {
				return nil
			}
			return handler(ctx, envelope)
		})
	}
}

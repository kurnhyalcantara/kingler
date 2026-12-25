// Package event memuat envelope domain event.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type Envelope struct {
	EventID       string          `json:"event_id"`
	EventType     string          `json:"event_type"`
	EventVersion  string          `json:"event_version"`
	OccurredAt    time.Time       `json:"occurred_at"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	CorrelationID string          `json:"correlation_id"`
	SourceService string          `json:"source_service"`
	Payload       json.RawMessage `json:"payload"`
}

func Decode(raw []byte) (envelope Envelope, err error) {
	err = json.Unmarshal(raw, &envelope)
	if err != nil {
		err = fmt.Errorf("event: decode envelope: %w", err)
		return
	}
	err = uuid.Validate(envelope.EventID)
	if err != nil {
		err = fmt.Errorf("event: event_id: %w", err)
		return
	}
	if envelope.EventType == "" {
		err = errors.New("event: event_type is empty")
	}
	return
}

// Package event defines the usage event and its validation rules.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"time"
)

const (
	maxIDLen       = 128
	maxMeterLen    = 64
	maxProperties  = 4096 // bytes of marshalled properties
	maxFutureSkew  = 5 * time.Minute
	maxQuantityLen = 40
)

var (
	idPattern    = regexp.MustCompile(`^[A-Za-z0-9._:-]+$`)
	meterPattern = regexp.MustCompile(`^[a-z][a-z0-9_.]*$`)
)

// Event is one unit of usage reported by a client.
// The tenant is never part of the payload: it comes from authentication.
type Event struct {
	EventID    string         `json:"event_id"`
	Meter      string         `json:"meter"`
	Quantity   json.Number    `json:"quantity"`
	OccurredAt time.Time      `json:"occurred_at"`
	Properties map[string]any `json:"properties,omitempty"`
}

// Validate checks an event against the ingest rules. now is injected for testing.
func (e *Event) Validate(now time.Time) error {
	if e.EventID == "" || len(e.EventID) > maxIDLen || !idPattern.MatchString(e.EventID) {
		return errors.New("event_id must be 1-128 characters of [A-Za-z0-9._:-]")
	}
	if e.Meter == "" || len(e.Meter) > maxMeterLen || !meterPattern.MatchString(e.Meter) {
		return errors.New("meter must be 1-64 characters, lowercase, starting with a letter")
	}
	if err := validateQuantity(e.Quantity); err != nil {
		return err
	}
	if e.OccurredAt.IsZero() {
		return errors.New("occurred_at is required")
	}
	if e.OccurredAt.After(now.Add(maxFutureSkew)) {
		return errors.New("occurred_at is too far in the future")
	}
	if len(e.Properties) > 0 {
		b, err := json.Marshal(e.Properties)
		if err != nil || len(b) > maxProperties {
			return fmt.Errorf("properties must marshal to at most %d bytes", maxProperties)
		}
	}
	return nil
}

// validateQuantity accepts a non-negative decimal with at most 6 fractional digits.
// Quantities stay as decimal strings end to end so sums never pick up float error.
func validateQuantity(q json.Number) error {
	s := q.String()
	if s == "" || len(s) > maxQuantityLen {
		return errors.New("quantity is required and must be a decimal number")
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return errors.New("quantity must be a decimal number")
	}
	if r.Sign() < 0 {
		return errors.New("quantity must not be negative")
	}
	scaled := new(big.Rat).Mul(r, big.NewRat(1_000_000, 1))
	if !scaled.IsInt() {
		return errors.New("quantity supports at most 6 decimal places")
	}
	return nil
}

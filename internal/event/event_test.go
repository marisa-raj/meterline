package event

import (
	"encoding/json"
	"testing"
	"time"
)

var now = time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

func valid() Event {
	return Event{
		EventID:    "evt_123",
		Meter:      "api.calls",
		Quantity:   json.Number("1"),
		OccurredAt: now.Add(-time.Minute),
	}
}

func TestValidate(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Event)
		wantErr bool
	}{
		{"valid", func(e *Event) {}, false},
		{"decimal quantity", func(e *Event) { e.Quantity = "12.345678" }, false},
		{"zero quantity", func(e *Event) { e.Quantity = "0" }, false},
		{"empty id", func(e *Event) { e.EventID = "" }, true},
		{"id with space", func(e *Event) { e.EventID = "a b" }, true},
		{"id too long", func(e *Event) {
			b := make([]byte, 129)
			for i := range b {
				b[i] = 'a'
			}
			e.EventID = string(b)
		}, true},
		{"uppercase meter", func(e *Event) { e.Meter = "Api" }, true},
		{"empty meter", func(e *Event) { e.Meter = "" }, true},
		{"negative quantity", func(e *Event) { e.Quantity = "-1" }, true},
		{"too many decimals", func(e *Event) { e.Quantity = "0.0000001" }, true},
		{"not a number", func(e *Event) { e.Quantity = "abc" }, true},
		{"missing quantity", func(e *Event) { e.Quantity = "" }, true},
		{"missing time", func(e *Event) { e.OccurredAt = time.Time{} }, true},
		{"far future", func(e *Event) { e.OccurredAt = now.Add(time.Hour) }, true},
		{"small clock skew ok", func(e *Event) { e.OccurredAt = now.Add(time.Minute) }, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := valid()
			c.mutate(&e)
			err := e.Validate(now)
			if (err != nil) != c.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, c.wantErr)
			}
		})
	}
}

// Fuzz target: Validate must never panic on arbitrary input.
func FuzzValidate(f *testing.F) {
	f.Add("evt_1", "api.calls", "1.5")
	f.Add("", "", "")
	f.Add("a", "b", "1e400")
	f.Fuzz(func(t *testing.T, id, meter, qty string) {
		e := Event{EventID: id, Meter: meter, Quantity: json.Number(qty), OccurredAt: now}
		_ = e.Validate(now)
	})
}

package sentry

import (
	"testing"
	"time"
)

func TestParseSentryEvent(t *testing.T) {
	// Simple message event
	payload1 := []byte(`{"message": "Test error", "level": "warning"}`)
	ev1, err := ParseSentryEvent(payload1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev1.Message != "Test error" {
		t.Errorf("expected message 'Test error', got %q", ev1.Message)
	}
	if ev1.Level != "warning" {
		t.Errorf("expected level 'warning', got %q", ev1.Level)
	}

	// Exception event
	payload2 := []byte(`{
		"exception": {
			"values": [
				{
					"type": "ZeroDivisionError",
					"value": "division by zero"
				}
			]
		}
	}`)
	ev2, err := ParseSentryEvent(payload2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev2.Message != "ZeroDivisionError: division by zero" {
		t.Errorf("expected 'ZeroDivisionError: division by zero', got %q", ev2.Message)
	}
}

func TestParseEnvelope(t *testing.T) {
	envelopeData := []byte("{\"event_id\":\"9ec79c33ec9942ab8353589fcb074ad9\"}\n{\"type\":\"event\",\"content_type\":\"application/json\"}\n{\"message\":\"Hello world\"}\n")
	eventID, itemType, itemJSON, err := ParseEnvelope(envelopeData)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if eventID != "9ec79c33ec9942ab8353589fcb074ad9" {
		t.Errorf("unexpected eventID: %s", eventID)
	}
	if itemType != "event" {
		t.Errorf("unexpected itemType: %s", itemType)
	}
	if string(itemJSON) != "{\"message\":\"Hello world\"}" {
		t.Errorf("unexpected itemJSON: %s", string(itemJSON))
	}
}

func TestParseSentryEventCocoaPayload(t *testing.T) {
	// Sentry Cocoa sends `message` as an object and `timestamp` as a number.
	payload := []byte(`{"event_id":"9ec79c33ec9942ab8353589fcb074ad9","message":{"formatted":"Boom"},"timestamp":1700000000.5,"level":"error"}`)

	ev, err := ParseSentryEvent(payload)
	if err != nil {
		t.Fatalf("Cocoa payload should parse, got error: %v", err)
	}
	if ev.Message != "Boom" {
		t.Errorf("message = %q, want %q", ev.Message, "Boom")
	}
	if ev.Level != "error" {
		t.Errorf("level = %q, want %q", ev.Level, "error")
	}
	want := time.Unix(1700000000, 500000000).UTC().Format(time.RFC3339Nano)
	if ev.Timestamp != want {
		t.Errorf("timestamp = %q, want %q", ev.Timestamp, want)
	}
}

func TestNormalizeEventJSONMessageFallback(t *testing.T) {
	// The object carries `message` instead of `formatted`.
	ev, err := ParseSentryEvent([]byte(`{"message":{"message":"Fallback"}}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.Message != "Fallback" {
		t.Errorf("message = %q, want %q", ev.Message, "Fallback")
	}
}

func TestNormalizeEventJSONLeavesValidPayloadUntouched(t *testing.T) {
	payload := []byte(`{"message":"Test error","timestamp":"2026-01-01T12:00:00Z"}`)
	if got := string(NormalizeEventJSON(payload)); got != string(payload) {
		t.Errorf("payload should be returned unchanged, got %s", got)
	}
}

func TestNormalizeEventJSONInvalidInput(t *testing.T) {
	payload := []byte(`not json`)
	if got := string(NormalizeEventJSON(payload)); got != string(payload) {
		t.Errorf("invalid JSON should be returned unchanged, got %s", got)
	}
}

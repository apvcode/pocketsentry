package sentry

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/pocketsentry/pocketsentry/internal/models"
)

// ParseSentryEvent unmarshals a JSON blob into a SentryEvent and resolves
// the message field.
func ParseSentryEvent(data []byte) (models.SentryEvent, error) {
	var ev models.SentryEvent
	if err := json.Unmarshal(NormalizeEventJSON(data), &ev); err != nil {
		return ev, fmt.Errorf("unmarshal event: %w", err)
	}
	ev.Message = ev.ExtractMessage()
	return ev, nil
}

// NormalizeEventJSON 把个别 SDK 的字段形态规整成 models 能接受的类型，避免整条事件
// 因为单个字段类型不符而反序列化失败（envelopeHandler 在解析失败时会静默丢弃事件）。
//
// 目前只处理两种形态：
//   - message 是对象 {"formatted": "..."}（Sentry Cocoa）→ 取 formatted / message 字符串
//   - timestamp 是数字（Unix 秒，可带小数，Sentry Cocoa）→ 转成 RFC3339 字符串
//
// 只改写这两个顶层字段，其余内容原样保留；已经是字符串时不做任何改动。
func NormalizeEventJSON(data []byte) []byte {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return data
	}

	changed := false
	if msg, ok := raw["message"]; ok {
		if s, ok := messageToString(msg); ok {
			if b, err := json.Marshal(s); err == nil {
				raw["message"] = b
				changed = true
			}
		}
	}
	if ts, ok := raw["timestamp"]; ok {
		if s, ok := timestampToString(ts); ok {
			if b, err := json.Marshal(s); err == nil {
				raw["timestamp"] = b
				changed = true
			}
		}
	}
	if !changed {
		return data
	}

	out, err := json.Marshal(raw)
	if err != nil {
		return data
	}
	return out
}

// messageToString 处理 message 为对象的形态，返回值第二个元素表示是否需要改写。
func messageToString(b []byte) (string, bool) {
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", false
	}
	var obj struct {
		Formatted string `json:"formatted"`
		Message   string `json:"message"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return "", false
	}
	if obj.Formatted != "" {
		return obj.Formatted, true
	}
	return obj.Message, true
}

// timestampToString 处理 timestamp 为数字（Unix 秒，可带小数）的形态。
func timestampToString(b []byte) (string, bool) {
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 || trimmed[0] == '"' {
		return "", false
	}
	var sec float64
	if err := json.Unmarshal(trimmed, &sec); err != nil {
		return "", false
	}
	whole := int64(sec)
	nsec := int64((sec - float64(whole)) * float64(time.Second))
	return time.Unix(whole, nsec).UTC().Format(time.RFC3339Nano), true
}

// ParseEnvelope handles the Sentry envelope format (NDJSON) and returns the event ID, item Type, and its raw JSON payload.
func ParseEnvelope(raw []byte) (string, string, []byte, error) {
	lines := SplitEnvelopeLines(raw)
	if len(lines) == 0 {
		return "", "", nil, fmt.Errorf("empty envelope")
	}

	var envelopeHeader struct {
		EventID string `json:"event_id"`
	}
	_ = json.Unmarshal(lines[0], &envelopeHeader)

	for i := 1; i+1 < len(lines); i += 2 {
		var itemHeader struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(lines[i], &itemHeader); err != nil {
			continue
		}

		itemType := strings.ToLower(itemHeader.Type)
		switch itemType {
		case "event", "error", "transaction", "":
			return envelopeHeader.EventID, itemType, lines[i+1], nil
		default:
			continue
		}
	}

	// Fallback: brute-force — try every line as an event payload.
	for _, line := range lines[1:] {
		var partial struct {
			EventID string `json:"event_id"`
			Message string `json:"message"`
		}
		if err := json.Unmarshal(line, &partial); err == nil && partial.Message != "" {
			return envelopeHeader.EventID, "event", line, nil
		}
	}

	return "", "", nil, fmt.Errorf("no parseable event found in envelope (%d lines)", len(lines))
}

// SplitEnvelopeLines splits envelope bytes by newlines, skipping empty lines.
func SplitEnvelopeLines(data []byte) [][]byte {
	parts := bytes.Split(data, []byte("\n"))
	lines := make([][]byte, 0, len(parts))
	for _, p := range parts {
		p = bytes.TrimSpace(p)
		if len(p) > 0 {
			lines = append(lines, p)
		}
	}
	return lines
}

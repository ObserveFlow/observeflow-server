package event

import "strings"

// ValidTraceID returns id lowercased when it is a valid W3C trace ID (32 hex
// characters, not all zero), else "".
func ValidTraceID(id string) string { return validHexID(id, 32) }

// ValidSpanID returns id lowercased when it is a valid span ID (16 hex
// characters, not all zero), else "".
func ValidSpanID(id string) string { return validHexID(id, 16) }

func validHexID(id string, n int) string {
	if len(id) != n {
		return ""
	}
	id = strings.ToLower(id)
	zero := true
	for i := 0; i < n; i++ {
		c := id[i]
		switch {
		case c == '0':
		case c >= '1' && c <= '9', c >= 'a' && c <= 'f':
			zero = false
		default:
			return ""
		}
	}
	if zero {
		return ""
	}
	return id
}

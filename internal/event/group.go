package event

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
)

// groupingFrames is how many stack frames feed an error's fingerprint.
const groupingFrames = 5

// IsError reports whether e is an error report, which is grouped into an
// issue, rather than a plain log line. Errors carry an error type or have
// error severity.
func (e *Event) IsError() bool {
	return e.ErrorType != "" || e.Severity == SeverityError
}

// Group sets e.Fingerprint and e.Culprit for error events and clears them
// for everything else.
//
// The fingerprint hashes the error type and the function and file of the
// top in-project frames (or of the top frames when none is in the project).
// Line numbers are left out so editing a file does not split an issue.
//
// The message, with numbers and identifiers masked so "user 41 not found"
// and "user 42 not found" stay together, is added when the stack cannot tell
// errors apart: when there is no stack, and when the error type is a generic
// one (Go's errors.New and fmt.Errorf types), which many different errors
// share.
func Group(e *Event) {
	e.Fingerprint, e.Culprit = "", ""
	if !e.IsError() {
		return
	}
	frames := groupFrames(e.Stack)
	h := sha256.New()
	fmt.Fprintf(h, "type:%s\n", e.ErrorType)
	for _, f := range frames {
		fmt.Fprintf(h, "frame:%s|%s\n", f.Function, f.File)
	}
	if len(frames) > 0 {
		top := frames[0]
		e.Culprit = top.Function
		if top.File != "" {
			e.Culprit = fmt.Sprintf("%s (%s:%d)", top.Function, top.File, top.Line)
		}
	}
	if len(frames) == 0 || genericErrorTypes[e.ErrorType] {
		fmt.Fprintf(h, "message:%s\n", maskMessage(e.Message))
	}
	e.Fingerprint = hex.EncodeToString(h.Sum(nil))[:24]
}

// genericErrorTypes are error types that say nothing about which error
// happened, so their messages take part in grouping.
var genericErrorTypes = map[string]bool{
	"*errors.errorString": true, // errors.New
	"*fmt.wrapError":      true, // fmt.Errorf with %w
	"*fmt.wrapErrors":     true, // fmt.Errorf with several %w
	"*errors.joinError":   true, // errors.Join
	"":                    true, // errors reported without a type
}

// groupFrames returns the frames that identify where an error happened: the
// top in-project ones, or the top ones when none is in the project.
func groupFrames(stack []Frame) []Frame {
	var out []Frame
	for _, f := range stack {
		if f.InProject {
			out = append(out, f)
			if len(out) == groupingFrames {
				return out
			}
		}
	}
	if len(out) > 0 {
		return out
	}
	return stack[:min(len(stack), groupingFrames)]
}

var (
	uuidPattern   = regexp.MustCompile(`(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)
	hexPattern    = regexp.MustCompile(`(?i)\b(0x)?[0-9a-f]{8,}\b`)
	numberPattern = regexp.MustCompile(`\d+(\.\d+)?`)
	quotedPattern = regexp.MustCompile(`"[^"]*"|'[^']*'`)
)

// maskMessage replaces the variable parts of a message (quoted strings,
// UUIDs, long hex values and numbers) with placeholders.
func maskMessage(m string) string {
	m = quotedPattern.ReplaceAllString(m, `"?"`)
	m = uuidPattern.ReplaceAllString(m, "<uuid>")
	m = hexPattern.ReplaceAllString(m, "<hex>")
	m = numberPattern.ReplaceAllString(m, "<n>")
	return strings.TrimSpace(m)
}

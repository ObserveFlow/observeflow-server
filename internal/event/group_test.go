package event

import "testing"

func errEvent(errType, msg string, frames ...Frame) Event {
	return Event{Severity: SeverityError, ErrorType: errType, Message: msg, Stack: frames}
}

func grouped(e Event) Event {
	Group(&e)
	return e
}

func TestGroup(t *testing.T) {
	handler := Frame{Function: "booking.Create", File: "booking/handler.go", Line: 10, InProject: true}
	moved := handler
	moved.Line = 99
	lib := Frame{Function: "net/http.serve", File: "net/http/server.go", Line: 2000}

	a := grouped(errEvent("PanicError", "nil map", lib, handler))
	switch {
	case a.Fingerprint == "" || len(a.Fingerprint) != 24:
		t.Fatalf("fingerprint = %q", a.Fingerprint)
	case a.Culprit != "booking.Create (booking/handler.go:10)":
		t.Errorf("culprit = %q; the first in-project frame should be blamed", a.Culprit)
	}
	same := []Event{
		grouped(errEvent("PanicError", "a different message", lib, handler)),
		grouped(errEvent("PanicError", "nil map", lib, moved)), // only the line changed
		grouped(errEvent("PanicError", "nil map", handler)),    // library frames do not count when in-project ones exist
	}
	for i, e := range same {
		if e.Fingerprint != a.Fingerprint {
			t.Errorf("case %d: fingerprint %q, want %q", i, e.Fingerprint, a.Fingerprint)
		}
	}
	if b := grouped(errEvent("ValueError", "nil map", lib, handler)); b.Fingerprint == a.Fingerprint {
		t.Error("a different error type shares the fingerprint")
	}
	if c := grouped(errEvent("PanicError", "nil map", lib)); c.Fingerprint == a.Fingerprint || c.Culprit != "net/http.serve (net/http/server.go:2000)" {
		t.Errorf("library-only stack: %+v", c)
	}
}

func TestGroupWithoutStackMasksVariableParts(t *testing.T) {
	a := grouped(errEvent("NotFound", `user 41 not found in "eu-west" (request 3fa85f64-5717-4562-b3fc-2c963f66afa6)`))
	b := grouped(errEvent("NotFound", `user 42 not found in "us-east" (request 0b2c3d4e-0000-4000-8000-000000000001)`))
	c := grouped(errEvent("NotFound", "order 7 not found"))
	if a.Fingerprint != b.Fingerprint {
		t.Error("messages differing only in numbers, quotes and ids are split")
	}
	if a.Fingerprint == c.Fingerprint {
		t.Error("different messages share the fingerprint")
	}
	if a.Culprit != "" {
		t.Errorf("culprit without a stack = %q", a.Culprit)
	}
}

func TestGroupSkipsLogLines(t *testing.T) {
	e := Event{Severity: SeverityWarning, Message: "slow", Fingerprint: "stale", Culprit: "stale"}
	Group(&e)
	if e.Fingerprint != "" || e.Culprit != "" {
		t.Errorf("log line grouped: %+v", e)
	}
	// An error type makes an event an error at any severity.
	w := grouped(Event{Severity: SeverityWarning, ErrorType: "Timeout", Message: "slow"})
	if w.Fingerprint == "" {
		t.Error("warning with an error type was not grouped")
	}
}

func TestGroupGenericGoErrorsByMessage(t *testing.T) {
	main := Frame{Function: "main.main", File: "main.go", Line: 20, InProject: true}
	later := main
	later.Line = 31
	declined0 := grouped(errEvent("*errors.errorString", "card declined (attempt 0)", main))
	declined1 := grouped(errEvent("*errors.errorString", "card declined (attempt 1)", later))
	notFound := grouped(errEvent("*errors.errorString", "booking not found", later))
	if declined0.Fingerprint != declined1.Fingerprint {
		t.Error("the same generic error from the same function is split")
	}
	if declined0.Fingerprint == notFound.Fingerprint {
		t.Error("different generic errors from the same function share an issue")
	}
	// Specific types still group by stack, whatever the message.
	a := grouped(errEvent("*booking.NotFoundError", "booking 1 not found", main))
	b := grouped(errEvent("*booking.NotFoundError", "no booking for that reference", main))
	if a.Fingerprint != b.Fingerprint {
		t.Error("a specific error type is split by its message")
	}
}

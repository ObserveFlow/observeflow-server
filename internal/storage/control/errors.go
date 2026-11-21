package control

import "errors"

// ErrNotFound means the record does not exist, or exists in another
// organization. The two cases are deliberately indistinguishable, so callers
// cannot learn about other tenants' data.
var ErrNotFound = errors.New("control: not found")

// ErrInvalid means the caller passed a record that breaks the store's
// contract: an empty ID, or children that do not belong to their parent. It
// signals a bug in the caller; user input is validated before it gets here.
var ErrInvalid = errors.New("control: invalid record")

// ConflictError reports a unique rule the write would break. Field names the
// input that collided, such as "email" or "slug", so the API can show the
// message next to that field.
type ConflictError struct {
	Field string
}

func (e *ConflictError) Error() string {
	return "control: conflict on " + e.Field
}

// Is makes errors.Is(err, ErrConflict) true for every ConflictError.
func (e *ConflictError) Is(target error) bool {
	_, ok := target.(*ConflictError)
	return ok
}

// ErrConflict matches any ConflictError with errors.Is.
var ErrConflict error = &ConflictError{}

// Conflict returns a ConflictError for field.
func Conflict(field string) error {
	return &ConflictError{Field: field}
}

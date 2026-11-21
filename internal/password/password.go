// Package password hashes and checks user passwords with Argon2id.
//
// Hashes use the PHC string format,
//
//	$argon2id$v=19$m=65536,t=3,p=2$<salt>$<key>
//
// with unpadded standard base64. Each hash records its own parameters, so the
// defaults can be raised later: existing hashes still verify, and NeedsRehash
// says when to replace one at the next sign-in.
package password

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"golang.org/x/crypto/argon2"
)

// Params are Argon2id cost parameters.
type Params struct {
	Memory  uint32 // KiB
	Time    uint32 // iterations
	Threads uint8
	SaltLen uint32
	KeyLen  uint32
}

// Default follows RFC 9106's second recommended option (64 MiB, 3 passes)
// with two lanes. One hash takes about 64 MiB while it runs, which bounds how
// many sign-ins a server should verify at once.
var Default = Params{Memory: 64 * 1024, Time: 3, Threads: 2, SaltLen: 16, KeyLen: 32}

const (
	// MinLength is the shortest password accepted, in characters.
	MinLength = 10
	// MaxBytes caps the input so hashing cannot be used to burn CPU.
	MaxBytes = 1024
)

var (
	ErrTooShort  = fmt.Errorf("password must be at least %d characters", MinLength)
	ErrTooLong   = fmt.Errorf("password must be at most %d bytes", MaxBytes)
	ErrMalformed = errors.New("password: malformed hash")
)

// Check reports whether pw meets the password rules.
func Check(pw string) error {
	if len(pw) > MaxBytes {
		return ErrTooLong
	}
	if utf8.RuneCountInString(pw) < MinLength {
		return ErrTooShort
	}
	return nil
}

// Hash returns the PHC string for pw with the default parameters. It does not
// apply Check; callers check new passwords first.
func Hash(pw string) (string, error) {
	return hashWith(pw, Default)
}

func hashWith(pw string, p Params) (string, error) {
	if len(pw) > MaxBytes {
		return "", ErrTooLong
	}
	salt := make([]byte, p.SaltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	key := argon2.IDKey([]byte(pw), salt, p.Time, p.Memory, p.Threads, p.KeyLen)
	enc := base64.RawStdEncoding
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s", argon2.Version, p.Memory, p.Time, p.Threads, enc.EncodeToString(salt), enc.EncodeToString(key)), nil
}

// Verify reports whether pw matches hash. It returns ErrMalformed for a hash
// it cannot read, so callers can tell corruption from a wrong password.
func Verify(hash, pw string) (bool, error) {
	if len(pw) > MaxBytes {
		return false, nil
	}
	p, salt, key, err := decode(hash)
	if err != nil {
		return false, err
	}
	got := argon2.IDKey([]byte(pw), salt, p.Time, p.Memory, p.Threads, uint32(len(key)))
	return subtle.ConstantTimeCompare(got, key) == 1, nil
}

// NeedsRehash reports whether hash was made with weaker parameters than the
// defaults, or cannot be read.
func NeedsRehash(hash string) bool {
	p, _, key, err := decode(hash)
	if err != nil {
		return true
	}
	return p.Memory < Default.Memory || p.Time < Default.Time || p.Threads < Default.Threads || uint32(len(key)) < Default.KeyLen
}

// maxMemory refuses hashes that would make Verify allocate absurd amounts.
const maxMemory = 4 * 1024 * 1024 // 4 GiB in KiB

func decode(hash string) (Params, []byte, []byte, error) {
	parts := strings.Split(hash, "$")
	// "", "argon2id", "v=19", "m=..,t=..,p=..", salt, key
	if len(parts) != 6 || parts[0] != "" || parts[1] != "argon2id" {
		return Params{}, nil, nil, ErrMalformed
	}
	var version int
	if _, err := fmt.Sscanf(parts[2], "v=%d", &version); err != nil || version != argon2.Version {
		return Params{}, nil, nil, ErrMalformed
	}
	var p Params
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &p.Memory, &p.Time, &p.Threads); err != nil {
		return Params{}, nil, nil, ErrMalformed
	}
	if p.Memory == 0 || p.Memory > maxMemory || p.Time == 0 || p.Time > 100 || p.Threads == 0 {
		return Params{}, nil, nil, ErrMalformed
	}
	salt, err1 := base64.RawStdEncoding.DecodeString(parts[4])
	key, err2 := base64.RawStdEncoding.DecodeString(parts[5])
	if err1 != nil || err2 != nil || len(salt) < 8 || len(key) < 16 {
		return Params{}, nil, nil, ErrMalformed
	}
	return p, salt, key, nil
}

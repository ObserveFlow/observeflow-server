package password

import (
	"errors"
	"strings"
	"testing"
)

// cheap keeps tests fast; production uses Default.
var cheap = Params{Memory: 1024, Time: 1, Threads: 1, SaltLen: 16, KeyLen: 32}

func TestHashAndVerify(t *testing.T) {
	h, err := hashWith("correct horse battery", cheap)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(h, "$argon2id$v=19$m=1024,t=1,p=1$") {
		t.Errorf("hash = %q, want a PHC argon2id string", h)
	}
	if ok, err := Verify(h, "correct horse battery"); !ok || err != nil {
		t.Errorf("Verify(right) = %v, %v", ok, err)
	}
	if ok, err := Verify(h, "correct horse batterY"); ok || err != nil {
		t.Errorf("Verify(wrong) = %v, %v", ok, err)
	}
	h2, _ := hashWith("correct horse battery", cheap)
	if h == h2 {
		t.Error("two hashes of one password are equal: the salt is not random")
	}
}

func TestDefaultParams(t *testing.T) {
	h, err := Hash("a reasonably long password")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(h, "$argon2id$v=19$m=65536,t=3,p=2$") {
		t.Errorf("hash = %q", h)
	}
	if NeedsRehash(h) {
		t.Error("a default hash needs a rehash")
	}
	weak, _ := hashWith("x", cheap)
	if !NeedsRehash(weak) {
		t.Error("a weaker hash does not need a rehash")
	}
}

func TestVerifyMalformed(t *testing.T) {
	for _, h := range []string{
		"",
		"plaintext",
		"$argon2i$v=19$m=1024,t=1,p=1$c2FsdHNhbHQ$a2V5a2V5a2V5a2V5a2V5",
		"$argon2id$v=16$m=1024,t=1,p=1$c2FsdHNhbHQ$a2V5a2V5a2V5a2V5a2V5",
		"$argon2id$v=19$m=999999999,t=1,p=1$c2FsdHNhbHQ$a2V5a2V5a2V5a2V5a2V5",
		"$argon2id$v=19$m=1024,t=1,p=1$!!!$a2V5a2V5a2V5a2V5a2V5",
	} {
		if ok, err := Verify(h, "whatever"); ok || !errors.Is(err, ErrMalformed) {
			t.Errorf("Verify(%q) = %v, %v; want ErrMalformed", h, ok, err)
		}
	}
}

func TestCheck(t *testing.T) {
	if err := Check("short"); !errors.Is(err, ErrTooShort) {
		t.Errorf("Check(short) = %v", err)
	}
	if err := Check("ééééééééé"); !errors.Is(err, ErrTooShort) {
		t.Errorf("9 characters (18 bytes) passed: %v", err)
	}
	if err := Check("long enough"); err != nil {
		t.Errorf("Check(ok) = %v", err)
	}
	if err := Check(strings.Repeat("a", MaxBytes+1)); !errors.Is(err, ErrTooLong) {
		t.Errorf("Check(huge) = %v", err)
	}
	if ok, _ := Verify("$argon2id$v=19$m=1024,t=1,p=1$c2FsdHNhbHQ$a2V5a2V5a2V5a2V5a2V5", strings.Repeat("a", MaxBytes+1)); ok {
		t.Error("an oversized password verified")
	}
}

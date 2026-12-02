package auth_test

import (
	"strings"
	"testing"

	"energy-mk/internal/auth"
)

func TestPasswordHashIsSaltedAndMemoryHard(t *testing.T) {
	params := auth.Params{Memory: 8 * 1024, Iterations: 2, Parallelism: 1, SaltLength: 16, KeyLength: 32}
	first, err := auth.HashPassword([]byte("correct horse battery staple"), params)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	second, err := auth.HashPassword([]byte("correct horse battery staple"), params)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	if first == second {
		t.Fatal("identical passwords produced identical hashes; the salt is not per-user")
	}
	if !strings.HasPrefix(first, "$argon2id$v=19$m=8192,t=2,p=1$") {
		t.Fatalf("hash = %q, want an argon2id PHC string with the configured cost", first)
	}
	if strings.Contains(first, "correct horse") {
		t.Fatal("hash contains the plaintext password")
	}
	parts := strings.Split(first, "$")
	if len(parts) != 6 || parts[4] == "" || parts[5] == "" {
		t.Fatalf("malformed PHC string: %q", first)
	}
}

func TestPasswordVerificationAcceptsOnlyTheMatchingPassword(t *testing.T) {
	params := auth.Params{Memory: 8 * 1024, Iterations: 2, Parallelism: 1, SaltLength: 16, KeyLength: 32}
	encoded, err := auth.HashPassword([]byte("s3cret-administrator-pass"), params)
	if err != nil {
		t.Fatalf("hash: %v", err)
	}
	ok, err := auth.VerifyPassword(encoded, []byte("s3cret-administrator-pass"))
	if err != nil || !ok {
		t.Fatalf("verify correct password = %v, %v", ok, err)
	}
	for _, wrong := range []string{"", "s3cret-administrator-pas", "S3cret-administrator-pass"} {
		ok, err := auth.VerifyPassword(encoded, []byte(wrong))
		if err != nil {
			t.Fatalf("verify %q: %v", wrong, err)
		}
		if ok {
			t.Fatalf("verify %q accepted", wrong)
		}
	}
}

func TestPasswordVerificationRejectsMalformedHashes(t *testing.T) {
	for _, encoded := range []string{
		"",
		"plaintext",
		"$argon2i$v=19$m=8192,t=2,p=1$c2FsdA$aGFzaA",
		"$argon2id$v=19$m=8192,t=2,p=1$not-base64$aGFzaA",
		"$argon2id$v=19$m=8192,t=2,p=1$c2FsdA$not-base64",
	} {
		if ok, err := auth.VerifyPassword(encoded, []byte("whatever")); err == nil && ok {
			t.Fatalf("malformed hash %q accepted", encoded)
		}
	}
}

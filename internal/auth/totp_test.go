package auth_test

import (
	"encoding/base32"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/auth"
)

// rfc6238Secret is the shared secret from RFC 6238 appendix B, expressed in the
// base32 form an authenticator application consumes.
var rfc6238Secret = base32.StdEncoding.WithPadding(base32.NoPadding).
	EncodeToString([]byte("12345678901234567890"))

func TestTOTPMatchesRFC6238VectorsTruncatedToSixDigits(t *testing.T) {
	// RFC 6238 appendix B (SHA-1) vectors, truncated to the 6 digits the
	// service accepts.
	vectors := []struct {
		unix int64
		want string
	}{
		{59, "287082"},
		{1111111109, "081804"},
		{1111111111, "050471"},
		{1234567890, "005924"},
		{2000000000, "279037"},
		{20000000000, "353130"},
	}
	for _, vector := range vectors {
		at := time.Unix(vector.unix, 0).UTC()
		got, err := auth.TOTPCodeAt(rfc6238Secret, at)
		if err != nil {
			t.Fatalf("code at %d: %v", vector.unix, err)
		}
		if got != vector.want {
			t.Errorf("code at %d = %q, want %q", vector.unix, got, vector.want)
		}
	}
}

func TestTOTPAcceptsOneStepOfClockSkew(t *testing.T) {
	now := time.Unix(1111111111, 0).UTC()
	previous, err := auth.TOTPCodeAt(rfc6238Secret, now.Add(-30*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	next, err := auth.TOTPCodeAt(rfc6238Secret, now.Add(30*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for name, code := range map[string]string{"previous step": previous, "next step": next} {
		if _, ok, err := auth.VerifyTOTP(rfc6238Secret, code, now, -1); err != nil || !ok {
			t.Fatalf("%s rejected: ok=%v err=%v", name, ok, err)
		}
	}
	far, err := auth.TOTPCodeAt(rfc6238Secret, now.Add(2*30*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := auth.VerifyTOTP(rfc6238Secret, far, now, -1); ok {
		t.Fatal("code two steps away accepted")
	}
}

func TestTOTPRejectsReplayWithinTheSkewWindow(t *testing.T) {
	now := time.Unix(1111111111, 0).UTC()
	code, err := auth.TOTPCodeAt(rfc6238Secret, now)
	if err != nil {
		t.Fatal(err)
	}
	step, ok, err := auth.VerifyTOTP(rfc6238Secret, code, now, -1)
	if err != nil || !ok {
		t.Fatalf("first use rejected: ok=%v err=%v", ok, err)
	}
	if _, ok, err := auth.VerifyTOTP(rfc6238Secret, code, now.Add(5*time.Second), step); err != nil || ok {
		t.Fatalf("replayed code accepted: ok=%v err=%v", ok, err)
	}
}

func TestTOTPRejectsWrongShapeAndWrongCode(t *testing.T) {
	now := time.Unix(1234567890, 0).UTC()
	for _, code := range []string{"", "12345", "1234567", "abcdef", " 123456", "000000"} {
		if _, ok, _ := auth.VerifyTOTP(rfc6238Secret, code, now, -1); ok {
			t.Fatalf("code %q accepted", code)
		}
	}
}

func TestGeneratedTOTPSecretIsHighEntropyAndUsable(t *testing.T) {
	first, err := auth.GenerateTOTPSecret()
	if err != nil {
		t.Fatal(err)
	}
	second, err := auth.GenerateTOTPSecret()
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("generated secrets repeat")
	}
	raw, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(first)
	if err != nil {
		t.Fatalf("secret is not base32: %v", err)
	}
	if len(raw) != 20 {
		t.Fatalf("secret entropy = %d bytes, want 20", len(raw))
	}
	if _, err := auth.TOTPCodeAt(first, time.Now()); err != nil {
		t.Fatalf("generated secret unusable: %v", err)
	}
}

func TestOtpauthURLIdentifiesServiceAndAccountWithoutAmbiguity(t *testing.T) {
	url := auth.OtpauthURL("Energy MK", "operator@example.test", rfc6238Secret)
	for _, want := range []string{
		"otpauth://totp/",
		"issuer=Energy+MK",
		"secret=" + rfc6238Secret,
		"digits=6",
		"period=30",
	} {
		if !strings.Contains(url, want) {
			t.Errorf("otpauth URL %q lacks %q", url, want)
		}
	}
	if strings.Contains(url, "operator@example.test") && !strings.Contains(url, "Energy%20MK:operator@example.test") {
		t.Errorf("label is not issuer-qualified: %q", url)
	}
}

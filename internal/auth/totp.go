package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/subtle"
	"encoding/base32"
	"encoding/binary"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// TOTP parameters. The accepted skew is documented as ±1 step (±30 s): a code
// from the immediately previous or next 30-second step is accepted so a
// slightly skewed authenticator clock does not lock the operator out.
const (
	TOTPPeriod    = 30 * time.Second
	TOTPDigits    = 6
	TOTPSkewSteps = 1
	TOTPSecretLen = 20
	TOTPIssuer    = "Energy MK"
)

var totpEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

// GenerateTOTPSecret returns a fresh 160-bit base32 secret.
func GenerateTOTPSecret() (string, error) {
	raw := make([]byte, TOTPSecretLen)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate totp secret: %w", err)
	}
	return totpEncoding.EncodeToString(raw), nil
}

// TOTPStep returns the RFC 6238 time-step counter for t.
func TOTPStep(t time.Time) int64 {
	return t.Unix() / int64(TOTPPeriod/time.Second)
}

// TOTPCodeAt derives the 6-digit code for the step containing t.
func TOTPCodeAt(secret string, t time.Time) (string, error) {
	return totpCodeAtStep(secret, TOTPStep(t))
}

func totpCodeAtStep(secret string, step int64) (string, error) {
	key, err := totpEncoding.DecodeString(strings.ToUpper(strings.TrimSpace(secret)))
	if err != nil {
		return "", fmt.Errorf("decode totp secret: %w", err)
	}
	if len(key) == 0 {
		return "", fmt.Errorf("totp secret is empty")
	}
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], uint64(step))
	mac := hmac.New(sha1.New, key)
	mac.Write(counter[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	value := binary.BigEndian.Uint32(sum[offset:offset+4]) & 0x7fffffff
	mod := uint32(1)
	for range TOTPDigits {
		mod *= 10
	}
	return fmt.Sprintf("%0*d", TOTPDigits, value%mod), nil
}

// VerifyTOTP checks code against the steps within the documented skew window
// around now. lastStep is the highest step already accepted for the secret; a
// match at or below it is a replay and is rejected. The returned step is only
// meaningful when ok is true.
func VerifyTOTP(secret, code string, now time.Time, lastStep int64) (int64, bool, error) {
	code = strings.TrimSpace(code)
	if len(code) != TOTPDigits {
		return 0, false, nil
	}
	for _, r := range code {
		if r < '0' || r > '9' {
			return 0, false, nil
		}
	}
	current := TOTPStep(now)
	matched := int64(-1)
	for delta := int64(-TOTPSkewSteps); delta <= TOTPSkewSteps; delta++ {
		step := current + delta
		if step < 0 {
			continue
		}
		want, err := totpCodeAtStep(secret, step)
		if err != nil {
			return 0, false, err
		}
		if subtle.ConstantTimeCompare([]byte(want), []byte(code)) == 1 {
			matched = step
			break
		}
	}
	if matched < 0 {
		return 0, false, nil
	}
	if matched <= lastStep {
		return 0, false, nil
	}
	return matched, true, nil
}

// OtpauthURL renders the standard otpauth:// enrollment URI.
func OtpauthURL(issuer, account, secret string) string {
	label := url.PathEscape(issuer + ":" + account)
	query := url.Values{
		"secret":    {secret},
		"issuer":    {issuer},
		"algorithm": {"SHA1"},
		"digits":    {fmt.Sprint(TOTPDigits)},
		"period":    {fmt.Sprint(int(TOTPPeriod / time.Second))},
	}
	return "otpauth://totp/" + label + "?" + query.Encode()
}

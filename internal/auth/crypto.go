package auth

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/hex"
	"fmt"
	"strings"
)

// Domain separation strings for the HMAC-based key derivation. Every key the
// service derives from operator-supplied material is bound to one purpose.
const (
	sessionKeyInfo  = "energy-mk/auth/session/v1"
	csrfKeyInfo     = "energy-mk/auth/csrf/v1"
	recoveryInfo    = "energy-mk/auth/recovery/v1"
	totpKeyInfo     = "energy-mk/auth/totp/v1"
	sessionTokenLen = 32
	csrfTokenLen    = 32
	recoveryCodeLen = 10
)

var tokenEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

// deriveKey returns a purpose-bound 256-bit key from master material.
func deriveKey(master []byte, info string) []byte {
	mac := hmac.New(sha256.New, master)
	mac.Write([]byte(info))
	return mac.Sum(nil)
}

// newToken returns n random bytes encoded as unpadded base32.
func newToken(n int) (string, error) {
	raw := make([]byte, n)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate random token: %w", err)
	}
	return tokenEncoding.EncodeToString(raw), nil
}

// sessionTokenHash is the value stored as sessions.token_hash. The raw token
// exists only in the client cookie, so a database leak does not yield a usable
// session.
func (s *Service) sessionTokenHash(token string) string {
	mac := hmac.New(sha256.New, s.sessionKey)
	mac.Write([]byte("token:" + token))
	return hex.EncodeToString(mac.Sum(nil))
}

// csrfTokenFor derives the per-session CSRF token from the session token. The
// server can therefore re-derive it while validating a request without storing
// it in recoverable form; only its hash is persisted.
func (s *Service) csrfTokenFor(sessionToken string) string {
	mac := hmac.New(sha256.New, s.csrfKey)
	mac.Write([]byte(sessionToken))
	return hex.EncodeToString(mac.Sum(nil))
}

func (s *Service) csrfTokenHash(csrfToken string) string {
	mac := hmac.New(sha256.New, s.csrfKey)
	mac.Write([]byte("hash:" + csrfToken))
	return hex.EncodeToString(mac.Sum(nil))
}

func (s *Service) csrfTokenMatches(sessionToken, presented string) bool {
	want := s.csrfTokenFor(sessionToken)
	return subtle.ConstantTimeCompare([]byte(want), []byte(presented)) == 1
}

// normalizeRecoveryCode removes the display grouping and case differences so
// an operator can paste a code with or without dashes.
func normalizeRecoveryCode(code string) string {
	replacer := strings.NewReplacer("-", "", " ", "", "\t", "")
	return strings.ToUpper(replacer.Replace(strings.TrimSpace(code)))
}

func (s *Service) recoveryCodeHash(code string) (string, error) {
	normalized := normalizeRecoveryCode(code)
	raw, err := tokenEncoding.DecodeString(normalized)
	if err != nil || len(raw) != recoveryCodeLen {
		return "", fmt.Errorf("recovery code has an invalid shape")
	}
	mac := hmac.New(sha256.New, s.recoveryPepper)
	mac.Write(raw)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

// generateRecoveryCodes returns count fresh codes in their display form.
func generateRecoveryCodes(count int) ([]string, error) {
	codes := make([]string, 0, count)
	for range count {
		raw := make([]byte, recoveryCodeLen)
		if _, err := rand.Read(raw); err != nil {
			return nil, fmt.Errorf("generate recovery code: %w", err)
		}
		encoded := tokenEncoding.EncodeToString(raw)
		grouped := encoded[0:4] + "-" + encoded[4:8] + "-" + encoded[8:12] + "-" + encoded[12:16]
		codes = append(codes, grouped)
	}
	return codes, nil
}

// sealSecret encrypts the TOTP secret with AES-256-GCM. The nonce is prefixed
// to the ciphertext; the additional data binds it to its purpose.
func (s *Service) sealSecret(plaintext []byte) ([]byte, error) {
	gcm, err := newGCM(s.totpKey)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}
	return gcm.Seal(nonce, nonce, plaintext, []byte("totp-secret")), nil
}

func (s *Service) openSecret(sealed []byte) ([]byte, error) {
	if len(sealed) == 0 {
		return nil, fmt.Errorf("totp secret is not set")
	}
	gcm, err := newGCM(s.totpKey)
	if err != nil {
		return nil, err
	}
	if len(sealed) < gcm.NonceSize() {
		return nil, fmt.Errorf("totp secret is malformed")
	}
	nonce, body := sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():]
	plaintext, err := gcm.Open(nil, nonce, body, []byte("totp-secret"))
	if err != nil {
		return nil, fmt.Errorf("decrypt totp secret: %w", err)
	}
	return plaintext, nil
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create gcm: %w", err)
	}
	return gcm, nil
}

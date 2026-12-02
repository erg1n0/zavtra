package privacy_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/privacy"
)

func TestRedactingHandlerRemovesSecretsBodiesAndNames(t *testing.T) {
	const (
		botToken   = "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw"
		totpSecret = "JBSWY3DPEHPK3PXP"
		recovery   = "ABCD-EFGH"
		body       = "Світло зникло о 14:00, перевірте чергу"
		name       = "Іван Петренко"
	)
	var buf bytes.Buffer
	base := slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	logger := slog.New(privacy.NewRedactingHandler(base, botToken, totpSecret, recovery))

	logger.Info("delivery failed "+botToken,
		"intent_key", "intent-1",
		"error_class", "rate_limited",
		"body", body,
		"message_body", body,
		"totp_secret", totpSecret,
		"recovery_code", recovery,
		"username", name,
		"display_name", name,
		"nested", slog.GroupValue(
			slog.String("text", body),
			slog.String("token", botToken),
		),
	)

	output := buf.String()
	for _, forbidden := range []string{botToken, totpSecret, recovery, body, name} {
		if strings.Contains(output, forbidden) {
			t.Errorf("log contains forbidden value %q: %s", forbidden, output)
		}
	}
	if strings.Contains(output, "Світло") || strings.Contains(output, "Іван") {
		t.Errorf("log contains message or name fragment: %s", output)
	}
	for _, required := range []string{"intent-1", "rate_limited", "delivery failed"} {
		if !strings.Contains(output, required) {
			t.Errorf("log lost operational field %q: %s", required, output)
		}
	}
	if !strings.Contains(output, "[REDACTED]") {
		t.Errorf("log has no redaction marker: %s", output)
	}
}

func TestRedactorRedactsEmbeddedPatterns(t *testing.T) {
	redactor := privacy.NewRedactor()
	for _, value := range []string{
		"token 987654321:AAFakeTokenValueThatIsLongEnough123456789",
		"secret JBSWY3DPEHPK3PXP",
		"code WXYZ-2345",
	} {
		got := redactor.Redact(value)
		if got == value || !strings.Contains(got, "[REDACTED]") {
			t.Errorf("Redact(%q) = %q, want redaction", value, got)
		}
	}
}

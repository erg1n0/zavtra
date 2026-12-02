package announcement_test

import (
	"errors"
	"strings"
	"testing"

	"energy-mk/internal/announcement"
	"energy-mk/internal/apperr"
)

func TestRenderPreservesRestrictedFormattingAndEscapesText(t *testing.T) {
	renderer := announcement.HTMLRenderer{}
	rendered, err := renderer.Render(`<b>Увага</b>: <i>відключення</i> ` +
		`<a href="https://example.com/x?a=1&b=2">деталі</a> 10 < 20 & more`)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	want := `<b>Увага</b>: <i>відключення</i> ` +
		`<a href="https://example.com/x?a=1&amp;b=2">деталі</a> 10 &lt; 20 &amp; more`
	if rendered.Text != want {
		t.Fatalf("text = %q, want %q", rendered.Text, want)
	}
}

func TestRenderRejectsUnsupportedMarkupWithSpecificError(t *testing.T) {
	renderer := announcement.HTMLRenderer{}
	cases := map[string]string{
		"unsupported tag":    `<script>alert(1)</script>`,
		"attributes":         `<b class="title">text</b>`,
		"unclosed tag":       `<b>text`,
		"mismatched close":   `<b>text</i>`,
		"unsafe link scheme": `<a href="javascript:alert(1)">text</a>`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := renderer.Render(body)
			if err == nil {
				t.Fatal("render accepted invalid markup")
			}
			var validation *apperr.ValidationError
			if !errors.As(err, &validation) {
				t.Fatalf("error = %v, want validation error", err)
			}
			if validation.Field != "body" {
				t.Fatalf("field = %q, want body", validation.Field)
			}
			if !strings.Contains(validation.Err.Error(), "unsupported markup") {
				t.Fatalf("reason = %q, want specific unsupported markup message", validation.Err)
			}
		})
	}
}

func TestRenderRejectsEmptyBody(t *testing.T) {
	_, err := announcement.HTMLRenderer{}.Render("  \n\t ")
	if err == nil {
		t.Fatal("render accepted blank body")
	}
	var validation *apperr.ValidationError
	if !errors.As(err, &validation) || validation.Field != "body" {
		t.Fatalf("error = %v, want body validation error", err)
	}
}

func TestRenderRejectsBodyOverTelegramLimit(t *testing.T) {
	body := strings.Repeat("я", announcement.MaxBodyLength+1)
	_, err := announcement.HTMLRenderer{}.Render(body)
	if err == nil {
		t.Fatal("render accepted over-long body")
	}
	var validation *apperr.ValidationError
	if !errors.As(err, &validation) || !strings.Contains(validation.Err.Error(), "too long") {
		t.Fatalf("error = %v, want too-long body validation error", err)
	}
}

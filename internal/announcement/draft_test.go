package announcement_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/announcement"
	"energy-mk/internal/apperr"
)

func validDraft() announcement.Draft {
	return announcement.Draft{
		Body:     `<b>Увага</b>: планові відключення`,
		Priority: announcement.PriorityNormal,
		Audience: announcement.AllUsers(),
	}
}

func TestCreateRequiresBodyPriorityAndAudience(t *testing.T) {
	cases := map[string]struct {
		mutate func(*announcement.Draft)
		field  string
	}{
		"missing body":     {mutate: func(d *announcement.Draft) { d.Body = "   " }, field: "body"},
		"missing priority": {mutate: func(d *announcement.Draft) { d.Priority = "" }, field: "priority"},
		"unknown priority": {mutate: func(d *announcement.Draft) { d.Priority = "urgent" }, field: "priority"},
		"missing audience": {mutate: func(d *announcement.Draft) { d.Audience = announcement.Audience{} }, field: "audience"},
		"invalid audience": {mutate: func(d *announcement.Draft) { d.Audience = announcement.Audience{Kind: announcement.AudienceRegion} }, field: "audience"},
		"expiry before time": {mutate: func(d *announcement.Draft) {
			at := time.Date(2026, time.November, 18, 10, 0, 0, 0, time.UTC)
			expiry := at.Add(-time.Minute)
			d.ScheduledAt = &at
			d.ExpiresAt = &expiry
		}, field: "expires_at"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			draft := validDraft()
			tc.mutate(&draft)
			_, err := h.service.Create(context.Background(), "admin-1", draft, announcement.CreateOptions{})
			if err == nil {
				t.Fatal("create accepted invalid draft")
			}
			var validation *apperr.ValidationError
			if !errors.As(err, &validation) {
				t.Fatalf("error = %v, want validation error", err)
			}
			if validation.Field != tc.field {
				t.Fatalf("field = %q, want %q", validation.Field, tc.field)
			}
		})
	}
}

func TestCreateRejectsUnsupportedMarkupWithSpecificError(t *testing.T) {
	h := newHarness(t)
	draft := validDraft()
	draft.Body = `<script>alert(1)</script>`
	_, err := h.service.Create(context.Background(), "admin-1", draft, announcement.CreateOptions{})
	if err == nil {
		t.Fatal("create accepted unsupported markup")
	}
	var validation *apperr.ValidationError
	if !errors.As(err, &validation) || validation.Field != "body" {
		t.Fatalf("error = %v, want body validation error", err)
	}
	if !strings.Contains(validation.Err.Error(), "unsupported markup") {
		t.Fatalf("reason = %q, want specific unsupported markup message", validation.Err)
	}
	if items, _ := h.service.List(context.Background()); len(items) != 0 {
		t.Fatalf("stored %d announcements for invalid content", len(items))
	}
}

func TestCreateKeepsStableIdentifier(t *testing.T) {
	h := newHarness(t)
	created, err := h.service.Create(context.Background(), "admin-1", validDraft(), announcement.CreateOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.ID == "" {
		t.Fatal("created announcement has no identifier")
	}
	loaded, err := h.service.Get(context.Background(), created.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if loaded.ID != created.ID || loaded.ContentHash != created.ContentHash {
		t.Fatalf("stored identity = %q/%q, want %q/%q", loaded.ID, loaded.ContentHash, created.ID, created.ContentHash)
	}
}

func TestTemplateContentFillsDraftAndObeysFormatter(t *testing.T) {
	h := newHarness(t)
	template, err := h.service.CreateTemplate(context.Background(), "Відключення", "<b>{{queue}}</b>: {{when}}\n<a href=\"{{link}}\">Деталі</a>")
	if err != nil {
		t.Fatalf("create template: %v", err)
	}
	if template.ID == "" {
		t.Fatal("template has no identifier")
	}
	draft, err := h.service.DraftFromTemplate(context.Background(), template.ID, map[string]string{
		"queue": "1.1", "when": "сьогодні", "link": "https://example.com/schedule",
	})
	if err != nil {
		t.Fatalf("draft from template: %v", err)
	}
	want := `<b>1.1</b>: сьогодні` + "\n" + `<a href="https://example.com/schedule">Деталі</a>`
	if draft.Body != want {
		t.Fatalf("body = %q, want %q", draft.Body, want)
	}
	draft.Priority = announcement.PriorityNormal
	draft.Audience = announcement.AllUsers()
	if _, err := h.service.Create(context.Background(), "admin-1", draft, announcement.CreateOptions{}); err != nil {
		t.Fatalf("create from filled template: %v", err)
	}
}

func TestTemplateRequiresValuesAndValidMarkup(t *testing.T) {
	h := newHarness(t)
	if _, err := h.service.CreateTemplate(context.Background(), "", "text"); err == nil {
		t.Fatal("template accepted empty name")
	}
	if _, err := h.service.CreateTemplate(context.Background(), "bad", "<unknown>text</unknown>"); err == nil {
		t.Fatal("template accepted unsupported markup")
	}
	template, err := h.service.CreateTemplate(context.Background(), "greeting", "Привіт, {{name}}")
	if err != nil {
		t.Fatalf("create template: %v", err)
	}
	if _, err := h.service.DraftFromTemplate(context.Background(), template.ID, nil); err == nil {
		t.Fatal("draft accepted missing template values")
	}
}

func TestListTemplatesReturnsSavedContent(t *testing.T) {
	h := newHarness(t)
	first, err := h.service.CreateTemplate(context.Background(), "one", "first")
	if err != nil {
		t.Fatalf("create first: %v", err)
	}
	second, err := h.service.CreateTemplate(context.Background(), "two", "second")
	if err != nil {
		t.Fatalf("create second: %v", err)
	}
	templates, err := h.service.Templates(context.Background())
	if err != nil {
		t.Fatalf("list templates: %v", err)
	}
	if len(templates) != 2 || templates[0].ID != first.ID || templates[1].ID != second.ID {
		t.Fatalf("templates = %+v, want %q then %q", templates, first.ID, second.ID)
	}
}

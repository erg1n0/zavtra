package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"testing"
	"time"
)

type failingAnnouncementHandler struct{}

func (failingAnnouncementHandler) Enabled(context.Context, slog.Level) bool { return true }
func (failingAnnouncementHandler) Handle(context.Context, slog.Record) error {
	return errors.New("sink failure")
}
func (h failingAnnouncementHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h failingAnnouncementHandler) WithGroup(string) slog.Handler      { return h }

func TestAnnouncementScheduleIndependentOfDiagnosticSink(t *testing.T) {
	for name, logger := range map[string]*slog.Logger{
		"error-only": slog.New(slog.NewJSONHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError})),
		"broken":     slog.New(failingAnnouncementHandler{}),
	} {
		t.Run(name, func(t *testing.T) {
			env := newTestEnvWithLogger(t, logger)
			response := env.post(t, "/admin/announcements/a1/schedule", url.Values{"scheduled_at": {"2026-11-18T10:00"}, "confirm": {"yes"}}, true)
			if response.Code != 303 {
				t.Fatalf("status = %d, want redirect", response.Code)
			}
			item := env.announcements.items[0]
			if item.State != "scheduled" || item.ScheduledAt == nil || item.ScheduledAt.Equal(testNow.Add(time.Hour)) {
				t.Fatalf("schedule not committed: %+v", item)
			}
		})
	}
}

func TestSupportAuditIndependentOfDiagnosticSink(t *testing.T) {
	for name, logger := range map[string]*slog.Logger{
		"error-only": slog.New(slog.NewJSONHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError})),
		"broken":     slog.New(failingAnnouncementHandler{}),
	} {
		t.Run(name, func(t *testing.T) {
			env := newTestEnvWithLogger(t, logger)
			response := env.get(t, "/admin/support/1")
			requireStatus(t, response, http.StatusOK)
			requireContains(t, response.Body.String(), "Олена")
			if len(env.support.audits) != 1 || env.support.audits[0] != testActor+":1" {
				t.Fatalf("audit calls = %v", env.support.audits)
			}
			env.support.auditErr = errors.New("audit unavailable")
			response = env.get(t, "/admin/support/1")
			requireStatus(t, response, http.StatusInternalServerError)
			requireAbsent(t, response.Body.String(), "Олена")
			if len(env.support.audits) != 1 {
				t.Fatalf("unexpected successful audit: %v", env.support.audits)
			}
		})
	}
}

func TestAnnouncementScheduleLogsOnlyChangedTransition(t *testing.T) {
	var output bytes.Buffer
	env := newTestEnvWithLogger(t, slog.New(slog.NewJSONHandler(&output, nil)))
	values := url.Values{"scheduled_at": {"2026-11-18T10:00"}, "confirm": {"yes"}}
	env.post(t, "/admin/announcements/a1/schedule", values, true)
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatalf("missing transition: %q: %v", output.String(), err)
	}
	if record["msg"] != "announcement committed" || record["action"] != "announcement.schedule" || record["component"] != "admin" {
		t.Fatalf("unexpected transition: %s", output.String())
	}
	output.Reset()
	env.post(t, "/admin/announcements/a1/schedule", values, true)
	if output.Len() != 0 {
		t.Fatalf("unchanged schedule logged: %s", output.String())
	}
}

func TestAnnouncementCancelLogsOnlyChangedTransition(t *testing.T) {
	var output bytes.Buffer
	env := newTestEnvWithLogger(t, slog.New(slog.NewJSONHandler(&output, nil)))
	values := url.Values{"confirm": {"yes"}}
	env.post(t, "/admin/announcements/a1/cancel", values, true)
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatalf("missing transition: %q: %v", output.String(), err)
	}
	if record["msg"] != "announcement committed" || record["action"] != "announcement.cancel" {
		t.Fatalf("unexpected transition: %s", output.String())
	}
	output.Reset()
	env.post(t, "/admin/announcements/a1/cancel", values, true)
	if output.Len() != 0 {
		t.Fatalf("unchanged cancellation logged: %s", output.String())
	}
}

func TestAnnouncementCreateLogsCommittedCreation(t *testing.T) {
	var output bytes.Buffer
	env := newTestEnvWithLogger(t, slog.New(slog.NewJSONHandler(&output, nil)))
	env.post(t, "/admin/announcements", url.Values{"body": {"sensitive text"}, "audience": {"all"}}, true)
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatalf("missing creation: %q: %v", output.String(), err)
	}
	if record["msg"] != "announcement committed" || record["action"] != "announcement.create" || len(record) != 5 {
		t.Fatalf("unexpected creation: %s", output.String())
	}
}

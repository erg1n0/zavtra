package admin_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/url"
	"testing"
)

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

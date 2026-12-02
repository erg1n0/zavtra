package telegram

import (
	"strings"
	"testing"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"log/slog"
	"time"
)

// progressStatus adds the optional refresh progress surface to the status fake.
type progressStatus struct {
	*fakeStatus
	running bool
}

func (s *progressStatus) RefreshInProgress(Scope) bool { return s.running }

func TestNowShowsProgressOnlyWhileRefreshIsRunning(t *testing.T) {
	h := newHarness(t)
	status := &progressStatus{
		fakeStatus: &fakeStatus{now: NowView{
			Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1",
			Source: "miyinvertor", State: model.StateNoScheduledOutages,
		}},
		running: true,
	}
	router, err := NewRouter(RouterOptions{
		Sender:   h.sender,
		Profiles: h.profiles,
		Status:   status,
		Clock:    clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)),
		Logger:   slog.New(slog.NewTextHandler(h.logs, nil)),
	})
	if err != nil {
		t.Fatalf("new router: %v", err)
	}
	h.router = router

	got := h.send(t, "/now")
	if !strings.Contains(got, refreshingText) {
		t.Fatalf("/now while refreshing = %q, want %q", got, refreshingText)
	}
	for _, emoji := range []string{"🔴", "🟡", "🟢"} {
		if strings.Contains(got, emoji) {
			t.Fatalf("/now while refreshing carried a status color %q", emoji)
		}
	}

	status.running = false
	got = h.send(t, "/now")
	if strings.Contains(got, refreshingText) {
		t.Fatalf("/now after refresh completed still shows progress: %q", got)
	}
	if !strings.Contains(got, "Немає даних") {
		t.Fatalf("/now after refresh completed = %q, want the resolved state", got)
	}
}

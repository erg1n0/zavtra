package app

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/telegram"
)

func TestCommittedRevisionJoinsDaySelection(t *testing.T) {
	var out bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f := newPipelineFixtureWithLogger(t, log)
	// The fixture transport is local and supplies the real parser with known pages.
	round := f.pipe.poller.PollScope(context.Background(), RefreshScope{Region: "mykolaiv"})
	if len(round.Results) == 0 {
		t.Fatalf("no accepted result: %v", round.Err)
	}
	sendDayCommand(t, f, "/day")
	records := recordsForMessage(t, &out, logging.MsgScheduleRevision)
	var selected map[string]any
	for _, r := range records {
		if r["stage"] == "select" {
			selected = r
		}
	}
	if selected == nil || selected["revision"] == nil {
		t.Fatalf("no selected revision: %v", records)
	}
	matched := false
	for _, r := range records {
		if r["stage"] == "commit" && r["revision"] == selected["revision"] && r["queue"] == selected["queue"] && r["date_label"] == selected["date_label"] && r["source"] == selected["source"] && r["operator"] == selected["operator"] && r["region"] == selected["region"] {
			matched = true
		}
	}
	if !matched {
		b, _ := json.Marshal(records)
		t.Fatalf("no committed match: %s", b)
	}
	if strings.Contains(out.String(), "777000") || strings.Contains(out.String(), "4242") {
		t.Fatal("identity leaked")
	}
}

func TestChangedCertaintyRevisionJoinsDaySelection(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f := newPipelineFixtureWithLogger(t, logger)
	ctx := context.Background()
	scope := telegram.Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	adapter := telegramStatus{pipeline: f.pipe}
	original := `Без світла: <span>07:30–10:00</span>, <span>14:30–19:00</span> · <em>можливо <span>10:00–10:30</span>, <span>19:00–20:30</span></em>`
	changed := `Без світла: <span>14:30–19:00</span> · <em>можливо <span>07:30–10:00</span>, <span>10:00–10:30</span>, <span>19:00–20:30</span></em>`
	page := string(f.fake.pages["mykolaiv"])
	if !strings.Contains(page, original) {
		t.Fatal("fixture no longer contains the expected first queue interval")
	}

	var revisions [2]string
	for i := range revisions {
		if i == 1 {
			f.fake.pages["mykolaiv"] = []byte(strings.Replace(page, original, changed, 1))
		}
		out.Reset()
		round := f.pipe.poller.PollScope(ctx, RefreshScope{Region: "mykolaiv"})
		if round.Err != nil || len(round.Results) == 0 {
			t.Fatalf("poll %d: results=%v err=%v", i, round.Results, round.Err)
		}
		view, err := adapter.Day(ctx, scope)
		if err != nil {
			t.Fatalf("day %d: %v", i, err)
		}
		wantCertainty := model.CertaintyDefinite
		if i == 1 {
			wantCertainty = model.CertaintyPossible
		}
		found := false
		for _, segment := range view.Segments {
			if segment.Kind == telegram.DaySegmentOutage && segment.StartLocal == "07:30" && segment.Certainty == wantCertainty {
				found = true
			}
		}
		if !found {
			t.Fatalf("day %d: missing 07:30 outage with certainty %s: %+v", i, wantCertainty, view.Segments)
		}
		f.pipe.logger = nil
		unlogged, unloggedErr := adapter.Day(ctx, scope)
		f.pipe.logger = logger
		if !reflect.DeepEqual(view, unlogged) || !reflect.DeepEqual(err, unloggedErr) {
			t.Fatalf("day %d changed with logging: view=%+v err=%v, unlogged=%+v err=%v", i, view, err, unlogged, unloggedErr)
		}
		records := recordsForMessage(t, &out, logging.MsgScheduleRevision)
		var commit, selectRecord map[string]any
		for _, record := range records {
			if record["source"] != "miyinvertor" || record["region"] != "mykolaiv" || record["operator"] != "mykolaivoblenergo" || record["queue"] != "1.1" || record["date_label"] != "2026-11-23" {
				continue
			}
			switch record["stage"] {
			case "commit":
				commit = record
			case "select":
				selectRecord = record
			}
		}
		if commit == nil || selectRecord == nil || commit["revision"] == nil || commit["revision"] != selectRecord["revision"] {
			t.Fatalf("poll %d: unmatched commit and select: %v", i, records)
		}
		revisions[i], _ = commit["revision"].(string)
		t.Logf("certainty revision %d: commit=%v select=%v", i, commit, selectRecord)
	}
	if revisions[0] == revisions[1] {
		t.Fatalf("certainty change retained revision %q", revisions[0])
	}
}

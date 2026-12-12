package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestPollSummaryIsDebugAndCountOnly(t *testing.T) {
	for _, tc := range []struct {
		name    string
		level   slog.Level
		updates []Update
		want    int
	}{
		{"empty-info", slog.LevelInfo, nil, 0},
		{"nonempty-info", slog.LevelInfo, []Update{{UpdateID: 987654321}}, 0},
		{"empty-debug", slog.LevelDebug, nil, 1},
		{"nonempty-debug", slog.LevelDebug, []Update{{UpdateID: 987654321}}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inbox, _ := newTestInbox(t)
			server := newUpdatesServer(t, tc.updates...)
			p := newTestPoller(t, server, inbox, HandlerFunc(func(context.Context, Update) error { return nil }))
			var out bytes.Buffer
			p.logger = slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: tc.level}))
			count, err := p.FetchAndCommit(context.Background())
			if err != nil || count != len(tc.updates) {
				t.Fatalf("count=%d err=%v", count, err)
			}
			if strings.Contains(out.String(), "987654321") || strings.Contains(out.String(), "update_id") {
				t.Fatalf("identifier leaked: %s", out.String())
			}
			dec := json.NewDecoder(&out)
			polls, commits := 0, 0
			for dec.More() {
				var record map[string]any
				if err := dec.Decode(&record); err != nil {
					t.Fatal(err)
				}
				if record["msg"] != "telegram poll completed" || record["count"] != float64(len(tc.updates)) {
					t.Fatalf("unexpected record: %v", record)
				}
				switch record["stage"] {
				case "poll":
					polls++
				case "commit":
					commits++
				default:
					t.Fatalf("unexpected stage: %v", record)
				}
			}
			wantCommits := 0
			if tc.want == 1 && len(tc.updates) != 0 {
				wantCommits = 1
			}
			if polls != tc.want || commits != wantCommits {
				t.Fatalf("polls=%d commits=%d want %d/%d", polls, commits, tc.want, wantCommits)
			}
		})
	}
}

package app

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/store"
)

func TestHistoryRecorderConcurrentRequests(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	group := newHistoryGroup(db, nil)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, err := group.Reserve(ctx, "official", "mykolaiv", "gpv")
			if err != nil {
				t.Error(err)
				return
			}
			if err := group.Finish(ctx, id, source.AttemptFacts{Status: 200, Succeeded: true, Bytes: 12, Elapsed: time.Millisecond}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	var count, coordinators, finished int
	err = db.QueryRowContext(ctx, `SELECT count(*),sum(coordinator),sum(CASE WHEN http_status=200 AND received_bytes=12 AND transport_class='ok' THEN 1 ELSE 0 END) FROM source_attempts`).Scan(&count, &coordinators, &finished)
	if err != nil {
		t.Fatal(err)
	}
	if count != 4 || coordinators != 1 || finished != 4 {
		t.Fatalf("attempts=%d coordinators=%d finished=%d", count, coordinators, finished)
	}
}

func TestHistoryCapturesEndpointBodiesWithinEvidenceBound(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "capture.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	g := newHistoryGroup(db, nil)
	id, err := g.Reserve(ctx, "official", "mykolaiv", "gpv")
	if err != nil {
		t.Fatal(err)
	}
	g.CaptureBody(ctx, id, []byte(" exact "))
	if string(g.attempts[0].body) != " exact " {
		t.Fatalf("body=%q", g.attempts[0].body)
	}
	large, err := g.Reserve(ctx, "official", "mykolaiv", "active")
	if err != nil {
		t.Fatal(err)
	}
	g.CaptureBody(ctx, large, make([]byte, 4194305))
	if g.attempts[1].body != nil || g.attempts[1].availability != "raw_too_large" {
		t.Fatalf("oversized body retained or not classified")
	}
}

func TestHistoryResultOnlyMarksChangeAfterConfirmedCommit(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "result.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	group := newHistoryGroup(db, nil)
	id, err := group.Reserve(ctx, "official", "mykolaiv", "gpv")
	if err != nil {
		t.Fatal(err)
	}
	if err := group.Finish(ctx, id, source.AttemptFacts{Status: 200, Succeeded: true, Class: "ok"}); err != nil {
		t.Fatal(err)
	}
	result := group.beginResult(ctx, "official", "mykolaiv", "mykolaivoblenergo")
	if result == "" {
		t.Fatal("missing result")
	}
	var changed sql.NullBool
	if err := db.QueryRowContext(ctx, `SELECT changed FROM source_results WHERE result_id=?`, result).Scan(&changed); err != nil {
		t.Fatal(err)
	}
	if changed.Valid {
		t.Fatal("pending result reports a change")
	}
	group.accept(ctx, result, true)
	var outcome string
	if err := db.QueryRowContext(ctx, `SELECT commit_outcome,changed FROM source_results WHERE result_id=?`, result).Scan(&outcome, &changed); err != nil {
		t.Fatal(err)
	}
	if outcome != "confirmed" || !changed.Valid || !changed.Bool {
		t.Fatalf("outcome=%s changed=%v", outcome, changed)
	}
}

type historyTestSource struct{}

func (historyTestSource) ID() model.SourceID                { return "official" }
func (historyTestSource) Capabilities() []source.Capability { return nil }
func (historyTestSource) Fetch(ctx context.Context, _ source.FetchRequest) ([]source.OperatorFetch, error) {
	recorder, id := source.BeginHistoryAttempt(ctx, "official", "mykolaiv", "gpv")
	if recorder != nil {
		_ = recorder.Finish(ctx, id, source.AttemptFacts{Status: 200, Succeeded: true, Class: "ok"})
	}
	return nil, nil
}

func TestPollSelectionRecordsRequests(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "poll.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	p := miyinvertorPoller{historyDB: db}
	_, _, _ = p.pollSelection(ctx, source.Region{ID: "mykolaiv"}, source.OperatorSelection{Source: historyTestSource{}, Capability: source.Capability{Region: "mykolaiv", Kind: source.CapabilitySchedules}}, "")
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM source_attempts WHERE http_status=200`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("recorded %d requests", count)
	}
}

type historyFailedSource struct{ historyTestSource }

func (historyFailedSource) Fetch(ctx context.Context, req source.FetchRequest) ([]source.OperatorFetch, error) {
	_, _ = (historyTestSource{}).Fetch(ctx, req)
	return []source.OperatorFetch{{Operator: "mykolaivoblenergo", Err: context.DeadlineExceeded}}, nil
}

func TestPollSelectionFinalizesFailedHistory(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "failed.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	p := miyinvertorPoller{historyDB: db, clock: clock.NewFakeClock(time.Now()), health: &fakeOperatorHealth{byOp: map[model.OperatorID]model.SourceHealth{}}}
	_, _, _ = p.pollSelection(ctx, source.Region{ID: "mykolaiv"}, source.OperatorSelection{Source: historyFailedSource{}, Capability: source.Capability{Region: "mykolaiv", Kind: source.CapabilitySchedules}}, "")
	var parse, commit string
	var changed sql.NullBool
	var sealed, expected, links int
	err = db.QueryRowContext(ctx, `SELECT r.parse_outcome,r.commit_outcome,r.changed,a.sealed,a.expected_results,(SELECT count(*) FROM source_result_attempts WHERE result_id=r.result_id) FROM source_results r JOIN source_attempts a ON a.attempt_id=r.coordinator_id`).Scan(&parse, &commit, &changed, &sealed, &expected, &links)
	if err != nil {
		t.Fatal(err)
	}
	if parse != "failed" || commit != "unattempted" || changed.Valid || sealed != 1 || expected != 1 || links != 1 {
		t.Fatalf("parse=%s commit=%s changed=%v sealed=%d expected=%d links=%d", parse, commit, changed, sealed, expected, links)
	}
}

func TestSourceHistoryCleanupRemovesExpiredAttempts(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "cleanup.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := store.ReserveSourceHistoryAttempt(ctx, db, store.SourceHistoryAttempt{ID: "old", GroupID: "group", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: time.Now().Add(-31 * 24 * time.Hour), Coordinator: true}); err != nil {
		t.Fatal(err)
	}
	p := Pipeline{db: db}
	p.cleanupSourceHistory(ctx, time.Now())
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM source_attempts`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("remaining attempts=%d err=%v", count, err)
	}
}

func TestHistoryResultLinksOnlyItsOperatorPage(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "links.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	g := newHistoryGroup(db, nil)
	for _, endpoint := range []string{"dnipro", "dnipro-cek"} {
		if _, err := g.Reserve(ctx, "miyinvertor", "dnipro", endpoint); err != nil {
			t.Fatal(err)
		}
	}
	id := g.beginResult(ctx, "miyinvertor", "dnipro", "dnem")
	var count int
	err = db.QueryRowContext(ctx, `SELECT count(*) FROM source_result_attempts l JOIN source_attempts a ON a.attempt_id=l.attempt_id WHERE l.result_id=? AND a.endpoint_id='dnipro-cek'`, id).Scan(&count)
	if err != nil || id == "" || count != 0 {
		t.Fatalf("id=%q unrelated links=%d err=%v", id, count, err)
	}
}

func TestHistoryRetryDoesNotMakeFailedAttemptAConsumer(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "retry.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	g := newHistoryGroup(db, nil)
	failed, err := g.Reserve(ctx, "official", "mykolaiv", "gpv")
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Finish(ctx, failed, source.AttemptFacts{Status: 500, Succeeded: false, Class: "status"}); err != nil {
		t.Fatal(err)
	}
	successful, err := g.Reserve(ctx, "official", "mykolaiv", "gpv")
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Finish(ctx, successful, source.AttemptFacts{Status: 200, Succeeded: true, Class: "ok"}); err != nil {
		t.Fatal(err)
	}
	result := g.beginResult(ctx, "official", "mykolaiv", "mykolaivoblenergo")
	if result == "" {
		t.Fatal("missing result")
	}
	var links int
	var linked string
	if err := db.QueryRowContext(ctx, `SELECT count(*),coalesce(max(a.attempt_id),'') FROM source_result_attempts l JOIN source_attempts a ON a.attempt_id=l.attempt_id WHERE l.result_id=?`, result).Scan(&links, &linked); err != nil {
		t.Fatal(err)
	}
	if links != 1 || linked != successful {
		t.Fatalf("linked attempts=%d selected=%q, want only %q", links, linked, successful)
	}
	var preserved int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM source_attempts WHERE attempt_id=? AND http_succeeded=0 AND transport_class='status'`, failed).Scan(&preserved); err != nil {
		t.Fatal(err)
	}
	if preserved != 1 {
		t.Fatal("failed retry attempt was not preserved")
	}
}

func TestHistoryAttemptChangeRequiresAllSealedConsumers(t *testing.T) {
	for _, tc := range []struct {
		name, second string
		firstChange  bool
		want         int // -1 means NULL
	}{
		{name: "one appended revision", second: "unchanged", firstChange: true, want: 1},
		{name: "all unchanged", second: "unchanged", firstChange: false, want: 0},
		{name: "failed consumer", second: "failed", firstChange: true, want: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := store.Open(ctx, filepath.Join(t.TempDir(), "aggregate.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			g := newHistoryGroup(db, nil)
			attempt, err := g.Reserve(ctx, "official", "mykolaiv", "gpv")
			if err != nil {
				t.Fatal(err)
			}
			if err := g.Finish(ctx, attempt, source.AttemptFacts{Status: 200, Succeeded: true, Class: "ok"}); err != nil {
				t.Fatal(err)
			}
			first := g.beginResult(ctx, "official", "mykolaiv", "mykolaivoblenergo")
			second := g.beginResult(ctx, "official", "mykolaiv", "mykolaivoblenergo")
			if first == "" || second == "" {
				t.Fatal("missing consumer results")
			}
			g.seal(ctx, 2)
			g.accept(ctx, first, tc.firstChange)
			var pending *int
			if err := db.QueryRowContext(ctx, `SELECT changed FROM source_attempts WHERE attempt_id=?`, attempt).Scan(&pending); err != nil {
				t.Fatal(err)
			}
			if pending != nil {
				t.Fatalf("attempt aggregate=%d before all consumers finalized", *pending)
			}
			if tc.second == "failed" {
				state := &historyResultState{group: g, id: second, parse: "failed", commit: "unattempted", stage: "fetch", class: "unknown"}
				state.finish(ctx)
			} else {
				g.accept(ctx, second, false)
			}
			var got *int
			if err := db.QueryRowContext(ctx, `SELECT changed FROM source_attempts WHERE attempt_id=?`, attempt).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if tc.want == -1 {
				if got != nil {
					t.Fatalf("attempt aggregate=%d, want NULL", *got)
				}
			} else if got == nil || *got != tc.want {
				t.Fatalf("attempt aggregate=%v, want %d", got, tc.want)
			}
		})
	}
}

func TestHistoryMissingEvidenceHasNoSelectedAttempt(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		finish     bool
	}{
		{name: "missing", want: "missing"},
		{name: "failed", want: "failed", finish: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := store.Open(ctx, filepath.Join(t.TempDir(), "metadata.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			g := newHistoryGroup(db, nil)
			attempt, err := g.Reserve(ctx, "official", "mykolaiv", "gpv")
			if err != nil {
				t.Fatal(err)
			}
			if tc.finish {
				if err := g.Finish(ctx, attempt, source.AttemptFacts{Status: 500, Succeeded: false, Class: "status"}); err != nil {
					t.Fatal(err)
				}
			}
			result := g.beginResult(ctx, "official", "mykolaiv", "mykolaivoblenergo")
			if result == "" {
				t.Fatal("missing result")
			}
			state := &historyResultState{group: g, id: result, parse: "rejected", commit: "unattempted", stage: "parse", class: "parse"}
			state.finish(ctx)
			var availability string
			var selected *string
			if err := db.QueryRowContext(ctx, `SELECT availability,selected_attempt_id FROM source_result_bodies WHERE result_id=?`, result).Scan(&availability, &selected); err != nil {
				t.Fatal(err)
			}
			if availability != tc.want || selected != nil {
				t.Fatalf("availability=%q selected=%v, want %q with no selected attempt", availability, selected, tc.want)
			}
		})
	}
}

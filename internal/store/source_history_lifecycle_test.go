package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestSourceHistorySealedFailureAggregate(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "lifecycle.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UTC()
	if err = ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: "a", GroupID: "g", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: now, Coordinator: true}); err != nil {
		t.Fatal(err)
	}
	if err = BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: "r", GroupID: "g", CoordinatorID: "a", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: now}, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if _, err = SourceHistoryGroupOutcome(ctx, db, "g"); err == nil {
		t.Fatal("unsealed group reported complete")
	}
	if err = SealSourceHistoryGroup(ctx, db, "g", 1); err != nil {
		t.Fatal(err)
	}
	if _, err = SourceHistoryGroupOutcome(ctx, db, "g"); err == nil {
		t.Fatal("pending consumer reported complete")
	}
	if err = FinalizeSourceHistoryResult(ctx, db, "r", SourceHistoryFinalization{CompletedAt: now, ParseOutcome: "failed", CommitOutcome: "unattempted", FailureStage: "fetch", FailureClass: "transport"}); err != nil {
		t.Fatal(err)
	}
	outcome, err := SourceHistoryGroupOutcome(ctx, db, "g")
	if err != nil || outcome != "failed" {
		t.Fatalf("outcome=%q err=%v", outcome, err)
	}
	if err = FinalizeAcceptedSourceHistory(ctx, db, "r", now, nil); err == nil {
		t.Fatal("final result overwritten")
	}
}

func TestSourceHistoryCatalogueOnlyConfirmedHasNoScheduleChange(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "catalogue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Unix(1, 0).UTC()
	if err := ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: "a", GroupID: "g", Source: "official", Region: "mykolaiv", Endpoint: "gav", Ordinal: 1, StartedAt: now, Coordinator: true}); err != nil {
		t.Fatal(err)
	}
	if err := BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: "r", GroupID: "g", CoordinatorID: "a", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: now}, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if err := SealSourceHistoryGroup(ctx, db, "g", 1); err != nil {
		t.Fatal(err)
	}
	if err := FinalizeSourceHistoryResult(ctx, db, "r", SourceHistoryFinalization{CompletedAt: now.Add(time.Second), ParseOutcome: "catalogue_only", CommitOutcome: "confirmed"}); err != nil {
		t.Fatal(err)
	}
	var parse, commit string
	var noChange bool
	if err := db.QueryRowContext(ctx, `SELECT parse_outcome,commit_outcome,changed IS NULL FROM source_results WHERE result_id='r'`).Scan(&parse, &commit, &noChange); err != nil {
		t.Fatal(err)
	}
	if parse != "catalogue_only" || commit != "confirmed" || !noChange {
		t.Fatalf("catalogue result: parse=%q commit=%q changed_is_null=%v", parse, commit, noChange)
	}
	for _, changed := range []int{0, 1} {
		if _, err := db.ExecContext(ctx, `UPDATE source_results SET changed=? WHERE result_id='r'`, changed); err == nil {
			t.Fatalf("catalogue-only result admitted changed=%d", changed)
		}
	}
	if outcome, err := SourceHistoryGroupOutcome(ctx, db, "g"); err != nil || outcome != "accepted" {
		t.Fatalf("catalogue group: outcome=%q err=%v", outcome, err)
	}
	if err := FinalizeAcceptedSourceHistory(ctx, db, "r", now.Add(time.Second), nil); err == nil {
		t.Fatal("catalogue result overwritten as schedule acceptance")
	}
}

func TestSourceHistoryAttemptChangeAggregate(t *testing.T) {
	type outcome struct {
		parse, commit string
		changed       *bool
	}
	for _, tc := range []struct {
		name       string
		outcomes   []outcome
		unconsumed bool
		want       int // -1 means NULL
	}{
		{name: "all unchanged", outcomes: []outcome{{"accepted", "confirmed", new(false)}, {"accepted", "confirmed", new(false)}}, want: 0},
		{name: "one append among consumers", outcomes: []outcome{{"accepted", "confirmed", new(true)}, {"accepted", "confirmed", new(false)}}, want: 1},
		{name: "mixed consumer outcomes", outcomes: []outcome{{"accepted", "confirmed", new(true)}, {"failed", "unattempted", nil}}, want: -1},
		{name: "unknown consumer outcome", outcomes: []outcome{{"accepted", "confirmed", new(false)}, {"failed", "unknown", nil}}, want: -1},
		{name: "catalogue only", outcomes: []outcome{{"catalogue_only", "confirmed", nil}}, want: -1},
		{name: "unconsumed attempt", outcomes: []outcome{{"accepted", "confirmed", new(false)}}, unconsumed: true, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := Open(ctx, filepath.Join(t.TempDir(), "attempt-change.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			now := time.Now().UTC()
			if err := ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: "a", GroupID: "g", Source: "official", Region: "mykolaiv", Endpoint: "gpv", Ordinal: 1, StartedAt: now, Coordinator: true}); err != nil {
				t.Fatal(err)
			}
			if tc.unconsumed {
				if err := ReserveSourceHistoryAttempt(ctx, db, SourceHistoryAttempt{ID: "b", GroupID: "g", Source: "official", Region: "mykolaiv", Endpoint: "active", Ordinal: 2, StartedAt: now}); err != nil {
					t.Fatal(err)
				}
				if err := CompleteSourceHistoryAttempt(ctx, db, "b", SourceHistoryAttemptCompletion{TransportClass: "ok", HTTPSucceeded: true, HTTPStatus: 200}); err != nil {
					t.Fatal(err)
				}
			}
			if err := CompleteSourceHistoryAttempt(ctx, db, "a", SourceHistoryAttemptCompletion{TransportClass: "ok", HTTPSucceeded: true, HTTPStatus: 200}); err != nil {
				t.Fatal(err)
			}
			ids := []string{"r1", "r2"}
			for i := range tc.outcomes {
				if err := BeginSourceHistoryResult(ctx, db, SourceHistoryResult{ID: ids[i], GroupID: "g", CoordinatorID: "a", Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo", RoundID: "round", ParserVersion: "v1", StartedAt: now}, []string{"a"}); err != nil {
					t.Fatal(err)
				}
			}
			if err := SealSourceHistoryGroup(ctx, db, "g", len(tc.outcomes)); err != nil {
				t.Fatal(err)
			}
			var before *int
			if err := db.QueryRowContext(ctx, `SELECT changed FROM source_attempts WHERE attempt_id='a'`).Scan(&before); err != nil {
				t.Fatal(err)
			}
			if before != nil {
				t.Fatalf("attempt aggregate=%d before consumers finalized", *before)
			}
			for i, o := range tc.outcomes {
				if o.parse == "accepted" {
					if err := FinalizeAcceptedSourceHistory(ctx, db, ids[i], now.Add(time.Second), o.changed); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := FinalizeSourceHistoryResult(ctx, db, ids[i], SourceHistoryFinalization{CompletedAt: now.Add(time.Second), ParseOutcome: o.parse, CommitOutcome: o.commit, FailureStage: "parse", FailureClass: "parse"}); err != nil {
						t.Fatal(err)
					}
				}
			}
			var got *int
			if err := db.QueryRowContext(ctx, `SELECT changed FROM source_attempts WHERE attempt_id='a'`).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if tc.want == -1 {
				if got != nil {
					t.Fatalf("attempt aggregate=%d, want NULL", *got)
				}
			} else if got == nil || *got != tc.want {
				t.Fatalf("attempt aggregate=%v, want %d", got, tc.want)
			}
			if tc.unconsumed {
				var idle *int
				if err := db.QueryRowContext(ctx, `SELECT changed FROM source_attempts WHERE attempt_id='b'`).Scan(&idle); err != nil {
					t.Fatal(err)
				}
				if idle != nil {
					t.Fatalf("unconsumed attempt aggregate=%d, want NULL", *idle)
				}
			}
		})
	}
}

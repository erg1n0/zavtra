package app

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/store"
	"energy-mk/internal/svitloauth"
	"energy-mk/internal/telegram"
)

func newCommandReadPipelineFixture(t *testing.T, logger *slog.Logger) (*pipelineFixture, *store.ReadOnlyDB) {
	t.Helper()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	readOnly, err := store.OpenReadOnly(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatalf("open read-only database: %v", err)
	}
	t.Cleanup(func() { _ = readOnly.Close() })
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
	seedDayBoundaryClearEmergency(t, db, now.Now())
	fake := &fakeTransport{t: t, pages: miyinvertorFixtures(t)}
	pipe, err := NewPipeline(context.Background(), PipelineDeps{
		Config: cfg, DB: db, CommandReader: readOnly.Conn, Clock: now,
		HTTPClient: &http.Client{Transport: fake}, Logger: logger,
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	seedPipelineReference(t, db)
	return &pipelineFixture{t: t, db: db, now: now, fake: fake, pipe: pipe}, readOnly
}

func seedCommandSchedule(t *testing.T, f *pipelineFixture) {
	t.Helper()
	now := f.now.Now()
	seedDayBoundaryHealthyHealth(t, f.db, now)
	seedDayBoundarySnapshot(t, f.db, "cmd-snap-2026-11-24", "2026-11-24",
		string(model.StateScheduled), now, []dayBoundaryInterval{{id: "cmd-2026-11-24", start: "10:00", end: "12:00"}})
}

func commandUpdate(command string) telegram.Update {
	return telegram.Update{UpdateID: 1, Message: &telegram.Message{
		MessageID: 10, From: &telegram.User{ID: 4242, FirstName: "Тест"},
		Chat: telegram.Chat{ID: 777000, Type: "private"}, Text: command,
	}}
}

func sendCommandReplies(t *testing.T, f *pipelineFixture, ctx context.Context, command string) []string {
	t.Helper()
	before := len(f.fake.sent())
	if err := f.pipe.HandleUpdate(ctx, commandUpdate(command)); err != nil {
		t.Fatalf("%s handle update: %v", command, err)
	}
	sends := f.fake.sent()[before:]
	if len(sends) == 0 {
		t.Fatalf("%s sent no reply", command)
	}
	texts := make([]string, 0, len(sends))
	for _, send := range sends {
		if send.chatID != 777000 {
			t.Fatalf("%s reply chat = %d, want 777000", command, send.chatID)
		}
		texts = append(texts, send.text)
	}
	return texts
}

func attachSvitloCommandReader(t *testing.T, pipe *Pipeline, db *sql.DB, now time.Time, dateLabel string) *store.ReadOnlyDB {
	t.Helper()
	readOnly, err := store.OpenReadOnly(context.Background(), databasePathForTest(t, db))
	if err != nil {
		t.Fatalf("open read-only database: %v", err)
	}
	t.Cleanup(func() { _ = readOnly.Close() })
	pipe.commandReader = readOnly.Conn
	seedSvitloObservationAt(t, db, now, dateLabel, "obs-command-gate", "digest-command-gate")
	return readOnly
}

func TestTelegramStatusReadsUseReadOnlyConnectionWhileWriterHeld(t *testing.T) {
	f, readOnly := newCommandReadPipelineFixture(t, nil)
	seedCommandSchedule(t, f)
	adapter := &telegramStatus{pipeline: f.pipe}
	ctx := context.Background()
	wantNow, err := adapter.Now(ctx, mykolaivScope)
	if err != nil {
		t.Fatalf("baseline Now: %v", err)
	}
	wantDay, err := adapter.Day(ctx, mykolaivScope)
	if err != nil {
		t.Fatalf("baseline Day: %v", err)
	}
	wantTomorrow, err := adapter.Tomorrow(ctx, mykolaivScope)
	if err != nil {
		t.Fatalf("baseline Tomorrow: %v", err)
	}
	wantRegion, err := adapter.Region(ctx, "mykolaiv")
	if err != nil {
		t.Fatalf("baseline Region: %v", err)
	}

	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `UPDATE profiles SET updated_at=updated_at WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	bound, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	gotNow, err := adapter.Now(bound, mykolaivScope)
	if err != nil {
		t.Fatalf("Now while writer held: %v", err)
	}
	gotDay, err := adapter.Day(bound, mykolaivScope)
	if err != nil {
		t.Fatalf("Day while writer held: %v", err)
	}
	gotTomorrow, err := adapter.Tomorrow(bound, mykolaivScope)
	if err != nil {
		t.Fatalf("Tomorrow while writer held: %v", err)
	}
	gotRegion, err := adapter.Region(bound, "mykolaiv")
	if err != nil {
		t.Fatalf("Region while writer held: %v", err)
	}
	if !reflect.DeepEqual(gotNow, wantNow) || !reflect.DeepEqual(gotDay, wantDay) ||
		!reflect.DeepEqual(gotTomorrow, wantTomorrow) || !reflect.DeepEqual(gotRegion, wantRegion) {
		t.Fatal("status views changed while writer held")
	}
	if gotNow.RegionName == "" || gotRegion.RegionName == "" || len(gotRegion.Groups) == 0 || gotRegion.Groups[0].OperatorName == "" {
		t.Fatalf("missing catalog labels: now=%+v region=%+v", gotNow, gotRegion)
	}
	if err := readOnly.Check(bound); err != nil {
		t.Fatal(err)
	}
	var queryOnly int
	if err := readOnly.Conn.QueryRowContext(bound, `SELECT query_only FROM pragma_query_only`).Scan(&queryOnly); err != nil || queryOnly != 1 {
		t.Fatalf("query_only = %d err=%v, want 1", queryOnly, err)
	}
}

func TestSvitloCommandReadGateFailClosedDenials(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	label := now.In(kyivLocation()).Format("2006-01-02")
	body := svitloTestPage(svitlo.ApprovedProfiles()["mykolaiv"], "Сьогодні")
	newFixture := func(t *testing.T) (*Pipeline, *sql.DB, *switchableSvitloProvider) {
		pipe, db, provider, _ := newSvitloDeliveryFixture(t, now, body)
		attachSvitloCommandReader(t, pipe, db, now, label)
		return pipe, db, provider
	}

	t.Run("authorized baseline", func(t *testing.T) {
		pipe, _, _ := newFixture(t)
		got, err := pipe.loadSnapshotsCommand(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
		if err != nil || len(got) == 0 {
			t.Fatalf("authorized command read snapshots=%d err=%v", len(got), err)
		}
	})
	cases := []struct {
		name  string
		setup func(t *testing.T, pipe *Pipeline, db *sql.DB, provider *switchableSvitloProvider)
	}{
		{"manifest read error", func(t *testing.T, _ *Pipeline, _ *sql.DB, p *switchableSvitloProvider) {
			p.set(svitloauth.Snapshot{}, false, errors.New("manifest unreadable"))
		}},
		{"missing manifest", func(t *testing.T, _ *Pipeline, _ *sql.DB, p *switchableSvitloProvider) {
			p.set(svitloauth.Snapshot{}, false, nil)
		}},
		{"invalid manifest", func(t *testing.T, _ *Pipeline, _ *sql.DB, p *switchableSvitloProvider) {
			p.set(svitloauth.Snapshot{}, false, svitloauth.ErrInvalidManifest)
		}},
		{"expired manifest", func(t *testing.T, _ *Pipeline, _ *sql.DB, p *switchableSvitloProvider) {
			s, _, _ := p.Current()
			s.Grant.ExpiresAt = now
			p.set(s, true, nil)
		}},
		{"not yet valid manifest", func(t *testing.T, _ *Pipeline, _ *sql.DB, p *switchableSvitloProvider) {
			s, _, _ := p.Current()
			s.Grant.NotBefore = now.Add(time.Hour)
			s.Grant.ExpiresAt = now.Add(2 * time.Hour)
			p.set(s, true, nil)
		}},
		{"digest mismatch", func(t *testing.T, _ *Pipeline, _ *sql.DB, p *switchableSvitloProvider) {
			s, _, _ := p.Current()
			s.Digest = strings.Repeat("b", 64)
			p.set(s, true, nil)
		}},
		{"inactive head", func(t *testing.T, _ *Pipeline, db *sql.DB, _ *switchableSvitloProvider) {
			if _, err := store.ReconcileSvitloAuthorization(ctx, db, store.SvitloReconcileInput{
				TombstoneState: store.SvitloStateRevoked, At: now.Add(time.Minute),
			}); err != nil {
				t.Fatal(err)
			}
		}},
		{"absent head", func(t *testing.T, _ *Pipeline, db *sql.DB, _ *switchableSvitloProvider) {
			if _, err := db.ExecContext(ctx, `DROP TRIGGER svitlo_authorization_head_no_delete`); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, `DELETE FROM svitlo_authorization_head`); err != nil {
				t.Fatal(err)
			}
		}},
		{"query error", func(t *testing.T, _ *Pipeline, db *sql.DB, _ *switchableSvitloProvider) {
			if _, err := db.ExecContext(ctx, `ALTER TABLE svitlo_authorization_head RENAME TO svitlo_authorization_head_absent`); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pipe, db, provider := newFixture(t)
			tc.setup(t, pipe, db, provider)
			got, err := pipe.loadSnapshotsCommand(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
			if err != nil {
				t.Fatalf("command read: %v", err)
			}
			if len(got) != 0 {
				t.Fatalf("denied gate returned reserved evidence: %+v", got)
			}
		})
	}
}

func TestSvitloCommandReadNeverEnforcesOnHeldWriter(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	label := now.In(kyivLocation()).Format("2006-01-02")
	for _, tc := range []struct {
		name string
		set  func(*switchableSvitloProvider)
	}{
		{"absent", func(p *switchableSvitloProvider) { p.set(svitloauth.Snapshot{}, false, nil) }},
		{"expired", func(p *switchableSvitloProvider) { p.set(svitloauth.Snapshot{}, false, svitloauth.ErrExpiredManifest) }},
		{"changed", func(p *switchableSvitloProvider) {
			s, _, _ := p.Current()
			s.Digest = strings.Repeat("c", 64)
			p.set(s, true, nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pipe, db, provider, _ := newSvitloDeliveryFixture(t, now, svitloTestPage(svitlo.ApprovedProfiles()["mykolaiv"], "Сьогодні"))
			ro := attachSvitloCommandReader(t, pipe, db, now, label)
			tc.set(provider)
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			if _, err := tx.ExecContext(ctx, `UPDATE profiles SET updated_at=updated_at WHERE id='profile-svitlo'`); err != nil {
				t.Fatal(err)
			}
			bound, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			got, err := pipe.loadSnapshotsCommand(bound, "mykolaiv", "mykolaivoblenergo", "1.1")
			if err != nil || len(got) != 0 {
				t.Fatalf("held-writer command read snapshots=%d err=%v", len(got), err)
			}
			if err := ro.Check(bound); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestReadOnlySvitloGateRejectsZeroGeneration(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	snapshot := svitloSnapshotForScopes(t, now, "mykolaiv")
	provider := &switchableSvitloProvider{}
	provider.set(snapshot, true, nil)
	db, err := sql.Open("turso", filepath.Join(t.TempDir(), "gate-zero.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, statement := range []string{
		`CREATE TABLE svitlo_authorization_head(id INTEGER PRIMARY KEY, generation INTEGER)`,
		`CREATE TABLE svitlo_authorization_generations(generation INTEGER, state TEXT, manifest_digest TEXT)`,
		`INSERT INTO svitlo_authorization_head(id,generation) VALUES(1,0)`,
		`INSERT INTO svitlo_authorization_generations(generation,state,manifest_digest) VALUES(0,'active','` + snapshot.Digest + `')`,
	} {
		if _, err := db.ExecContext(context.Background(), statement); err != nil {
			t.Fatal(err)
		}
	}
	pipe := &Pipeline{svitlo: &SvitloAuthority{provider: provider, now: func() time.Time { return now }}}
	if allowed, generation := pipe.readOnlySvitloGate(context.Background(), db); allowed || generation != 0 {
		t.Fatalf("gate allowed=%v generation=%d, want false/0", allowed, generation)
	}
}

func TestCommandReadFailureKeepsCopyAndBoundedLogWithoutFallback(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f, _ := newCommandReadPipelineFixture(t, logger)
	seedCommandSchedule(t, f)
	if _, err := f.db.ExecContext(context.Background(), `ALTER TABLE source_health RENAME TO source_health_gone`); err != nil {
		t.Fatal(err)
	}
	tx, err := f.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(context.Background(), `UPDATE profiles SET updated_at=updated_at WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}

	const unavailable = "Дані розкладу зараз недоступні. Спробуйте пізніше."
	for _, command := range []string{"/now", "/day", "/tomorrow", "/all"} {
		logs.Reset()
		bound, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		replies := sendCommandReplies(t, f, bound, command)
		cancel()
		if len(replies) != 1 || replies[0] != "<b>Home</b>\n"+unavailable {
			t.Fatalf("%s reply = %q, want the labelled unavailable copy", command, replies)
		}
		text := logs.String()
		if count := strings.Count(text, "telegram profile lookup failed"); count != 1 {
			t.Fatalf("%s profile failure logged %d times:\n%s", command, count, text)
		}
		if strings.Contains(text, "service failed") || strings.Contains(text, "deadline_exceeded") {
			t.Fatalf("%s logged command failure/deadline:\n%s", command, text)
		}
		if !strings.Contains(text, `"error_class":"internal"`) {
			t.Fatalf("%s lost internal error class:\n%s", command, text)
		}
		if strings.Contains(text, "source_health") || strings.Contains(replies[0], "source_health") {
			t.Fatalf("%s leaked raw database detail", command)
		}
	}
}

func TestCommandReadDeadlinePropagatesUnchanged(t *testing.T) {
	f, _ := newCommandReadPipelineFixture(t, nil)
	seedCommandSchedule(t, f)
	adapter := &telegramStatus{pipeline: f.pipe}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if _, err := adapter.Now(ctx, mykolaivScope); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Now error = %v, want context.DeadlineExceeded", err)
	}
}

func TestScheduleCommandsStayAvailableWhileWriterHeld(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f, readOnly := newCommandReadPipelineFixture(t, logger)
	seedCommandSchedule(t, f)

	var baseline [][]string
	for _, command := range []string{"/now", "/day", "/tomorrow", "/all"} {
		baseline = append(baseline, sendCommandReplies(t, f, context.Background(), command))
	}
	logs.Reset()

	tx, err := f.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(context.Background(), `UPDATE profiles SET updated_at=updated_at WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	for i, command := range []string{"/now", "/day", "/tomorrow", "/all"} {
		bound, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		got := sendCommandReplies(t, f, bound, command)
		cancel()
		if !reflect.DeepEqual(got, baseline[i]) {
			t.Fatalf("%s reply while writer held:\ngot  %q\nwant %q", command, got, baseline[i])
		}
	}
	text := logs.String()
	if strings.Contains(text, "deadline_exceeded") || strings.Contains(text, "service failed") {
		t.Fatalf("command failures while writer held:\n%s", text)
	}
	if err := readOnly.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	var queryOnly int
	if err := readOnly.Conn.QueryRowContext(context.Background(), `SELECT query_only FROM pragma_query_only`).Scan(&queryOnly); err != nil || queryOnly != 1 {
		t.Fatalf("query_only = %d err=%v, want 1", queryOnly, err)
	}
}

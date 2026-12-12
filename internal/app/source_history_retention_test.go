package app

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/store"
)

func TestPollRetainsChangedPublicationAndNotUnchanged(t *testing.T) {
	f := newPipelineFixture(t)
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{pages: map[string][]byte{"/grafik/dnipro": dnemBody(t), "/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html")}}
	p, _, _ := newOperatorPoller(t, dniproRegistry(t), now, transport)
	p.historyDB = f.db
	p.commit = &roundCommitStore{db: f.db}
	if round := p.Poll(context.Background()); round.Err != nil {
		t.Fatal(round.Err)
	}
	var bodies, links int
	if err := f.db.QueryRow(`SELECT count(*) FROM source_result_bodies WHERE purpose='changed_publication' AND availability='available'`).Scan(&bodies); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow(`SELECT count(*) FROM source_publication_bodies`).Scan(&links); err != nil {
		t.Fatal(err)
	}
	if bodies != 2 || links == 0 {
		t.Fatalf("changed bodies=%d links=%d", bodies, links)
	}
	if round := p.Poll(context.Background()); round.Err != nil {
		t.Fatal(round.Err)
	}
	var unchanged int
	if err := f.db.QueryRow(`SELECT count(*) FROM source_result_bodies b JOIN source_results r ON r.result_id=b.result_id WHERE r.changed=0`).Scan(&unchanged); err != nil {
		t.Fatal(err)
	}
	if unchanged != 0 {
		t.Fatalf("unchanged bodies=%d", unchanged)
	}
}

type unknownHistoryCommit struct{}

func (unknownHistoryCommit) SaveOperatorRound(context.Context, []model.Snapshot, model.SourceHealth, ...store.DNEMPublication) (bool, error) {
	return false, errors.New("unknown commit outcome")
}

func TestPollRetainsParserRejectionButNotUnknownCommit(t *testing.T) {
	f := newPipelineFixture(t)
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	transport := &recordingTransport{pages: map[string][]byte{
		"/grafik/dnipro":     []byte("<html>invalid publication</html>"),
		"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
	}}
	p, _, _ := newOperatorPoller(t, dniproRegistry(t), now, transport)
	p.historyDB = f.db
	p.commit = unknownHistoryCommit{}
	_ = p.Poll(context.Background())
	var rejected, changed, links int
	if err := f.db.QueryRow(`SELECT count(*) FROM source_result_bodies WHERE purpose='parser_rejection' AND endpoint_id='dnipro' AND availability='available'`).Scan(&rejected); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow(`SELECT count(*) FROM source_result_bodies WHERE purpose='changed_publication'`).Scan(&changed); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow(`SELECT count(*) FROM source_publication_bodies`).Scan(&links); err != nil {
		t.Fatal(err)
	}
	if rejected != 1 || changed != 0 || links != 0 {
		t.Fatalf("rejected=%d changed=%d links=%d", rejected, changed, links)
	}
}

func TestPollOversizedValidPublicationKeepsAbsenceReason(t *testing.T) {
	f := newPipelineFixture(t)
	now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
	large := append(readMiyinvertorFixture(t, "dnipro-cek.html"), []byte("<!--"+strings.Repeat("x", 4194304)+"-->")...)
	transport := &recordingTransport{pages: map[string][]byte{
		"/grafik/dnipro": dnemBody(t), "/grafik/dnipro-cek": large,
	}}
	p, _, _ := newOperatorPoller(t, dniproRegistry(t), now, transport)
	p.historyDB = f.db
	p.commit = &roundCommitStore{db: f.db}
	if round := p.Poll(context.Background()); round.Err != nil {
		t.Fatal(round.Err)
	}
	var count int
	if err := f.db.QueryRow(`SELECT count(*) FROM source_result_bodies WHERE endpoint_id='dnipro-cek' AND purpose='changed_publication' AND availability='raw_too_large' AND digest IS NULL`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("oversized evidence rows=%d", count)
	}
}

func TestHistoryDoesNotRetainSupersededSuccessfulAttempt(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	g := newHistoryGroup(f.db, nil)
	first, err := g.Reserve(ctx, "official", "mykolaiv", "gpv")
	if err != nil {
		t.Fatal(err)
	}
	g.CaptureBody(ctx, first, []byte("superseded"))
	if err := g.Finish(ctx, first, source.AttemptFacts{Succeeded: true, Status: 200}); err != nil {
		t.Fatal(err)
	}
	last, err := g.Reserve(ctx, "official", "mykolaiv", "gpv")
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Finish(ctx, last, source.AttemptFacts{Succeeded: true, Status: 200}); err != nil {
		t.Fatal(err)
	}
	id := g.beginResult(ctx, "official", "mykolaiv", "mykolaivoblenergo")
	g.accept(ctx, id, true)
	var availability string
	var selected sql.NullString
	if err := f.db.QueryRow(`SELECT availability,selected_attempt_id FROM source_result_bodies WHERE result_id=?`, id).Scan(&availability, &selected); err != nil {
		t.Fatal(err)
	}
	if availability != "missing" || selected.String != last {
		t.Fatalf("availability=%s selected=%v", availability, selected)
	}
}
